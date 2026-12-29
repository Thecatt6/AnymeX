import 'dart:async';
import 'dart:io';

import 'package:ffmpeg_kit_flutter_new_https_gpl/ffmpeg_kit.dart';
import 'package:path_provider/path_provider.dart';

import 'cast_proxy_server.dart';

/// On-the-fly transcoding of the source stream into a TV-friendly
/// H.264/AAC fragmented MP4, written to a temp file that the cast proxy
/// serves progressively (Range + chunked streaming of the growing file).
///
/// This fixes "format not supported" errors on strict DLNA/Chromecast
/// renderers (e.g. Philips Titan OS TVs) when the source is HLS, HEVC,
/// WebM or uses an audio codec the TV cannot decode.
class CastTranscoder {
  static bool _sessionActive = false;
  static File? _outputFile;
  static bool isTranscoding = false;

  /// Quality presets:
  /// - `fast`: 720p max, ultrafast preset (quick, low CPU/battery)
  /// - `high`: original resolution, veryfast preset (better quality)
  static const String qualityFast = 'fast';
  static const String qualityHigh = 'high';

  /// Starts transcoding [sourceUrl] (http(s) URL or local file path) in the
  /// background. ffmpeg runs asynchronously and writes a fragmented MP4 that
  /// grows over time; the cast proxy serves it while it is being written.
  ///
  /// Returns the output file path once the first bytes are available,
  /// or null if transcoding could not be started.
  static Future<String?> startTranscode({
    required String sourceUrl,
    Map<String, String>? headers,
    String quality = qualityFast,
  }) async {
    await stopTranscode();

    try {
      final tempDir = await getTemporaryDirectory();
      final outputPath = '${tempDir.path}/anymex_cast_transcode.mp4';
      final outputFile = File(outputPath);
      if (await outputFile.exists()) {
        await outputFile.delete();
      }
      _outputFile = outputFile;

      final args = <String>[
        '-hide_banner',
        '-loglevel', 'error',
        if (headers != null && headers.isNotEmpty) ...[
          '-headers',
          '${headers.entries.map((e) => '${e.key}: ${e.value}').join('\r\n')}\r\n',
        ],
        '-i', sourceUrl,
        '-map', '0:v:0',
        '-map', '0:a:0?',
        '-c:v', 'libx264',
        '-preset', quality == qualityHigh ? 'veryfast' : 'ultrafast',
        '-crf', quality == qualityHigh ? '20' : '28',
        if (quality != qualityHigh) ...['-vf', 'scale=-2:720'],
        '-c:a', 'aac',
        '-b:a', '128k',
        '-ac', '2',
        // Fragmented MP4: playable while it is being written.
        '-movflags', 'frag_keyframe+empty_moov+default_base_moof',
        '-frag_duration', '4000000',
        '-f', 'mp4',
        '-y',
        outputPath,
      ];

      isTranscoding = true;
      CastProxyServer.transcodedFilePath = outputPath;
      CastProxyServer.transcodedDone = false;

      // Run ffmpeg in the background and only update completion state.
      _sessionActive = true;
      await FFmpegKit.executeWithArgumentsAsync(args, (session) async {
        _sessionActive = false;
        isTranscoding = false;
        CastProxyServer.transcodedDone = true;
        try {
          final rc = await session.getReturnCode();
          if (rc == null || !rc.isValueSuccess()) {
            // Failure: drop the partial file so the proxy stops streaming.
            try {
              if (await outputFile.exists()) await outputFile.delete();
            } catch (_) {}
          }
        } catch (_) {}
      });

      // Wait until ffmpeg produced the first bytes (or failed to start).
      for (var i = 0; i < 75; i++) {
        if (await outputFile.exists() && await outputFile.length() > 0) {
          return outputPath;
        }
        if (!isTranscoding) break;
        await Future.delayed(const Duration(milliseconds: 200));
      }

      await stopTranscode();
      return null;
    } catch (_) {
      await stopTranscode();
      return null;
    }
  }

  static Future<void> stopTranscode() async {
    isTranscoding = false;
    CastProxyServer.transcodedDone = true;
    try {
      if (_sessionActive) await FFmpegKit.cancel();
    } catch (_) {}
    _sessionActive = false;
    try {
      final file = _outputFile;
      if (file != null && await file.exists()) {
        await file.delete();
      }
    } catch (_) {}
    _outputFile = null;
    CastProxyServer.transcodedFilePath = null;
  }
}
