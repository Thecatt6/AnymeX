import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';
import 'package:dlna_dart/dlna.dart' as dlna_pkg;
import 'package:dlna_dart/xmlParser.dart' as dlna_parser;
import 'package:get/get.dart';
import 'package:http/http.dart' as http;
import 'package:xml/xml.dart';
import 'package:anymex/utils/logger.dart';
import 'package:anymex/widgets/anymex_widgets/anymex_toast.dart';
import 'cast_proxy_server.dart';
import 'cast_v2_client.dart';
import 'cast_transcoder.dart';

enum CastProtocol { chromecast, dlna, roku }

class CastDevice {
  final String id;
  final String name;
  final String host;
  final int port;
  final String? serviceUrl;
  final CastProtocol protocol;
  final dlna_pkg.DLNADevice? dlnaDevice;

  CastDevice({
    required this.id,
    required this.name,
    required this.host,
    required this.port,
    this.serviceUrl,
    required this.protocol,
    this.dlnaDevice,
  });
}

class CastService extends GetxController {
  static CastService get instance {
    if (!Get.isRegistered<CastService>()) {
      return Get.put(CastService());
    }
    return Get.find<CastService>();
  }

  final RxList<CastDevice> discoveredDevices = <CastDevice>[].obs;
  final Rxn<CastDevice> connectedDevice = Rxn<CastDevice>();
  final RxBool isSearching = false.obs;
  final RxBool isCasting = false.obs;
  final RxBool isPlaying = true.obs;
  final Rx<Duration> castPosition = Duration.zero.obs;
  final Rx<Duration> castDuration = Duration.zero.obs;
  final RxnString castError = RxnString();

  dlna_pkg.DLNAManager? _dlnaManager;
  dlna_pkg.DLNADevice? _activeDlnaDevice;
  StreamSubscription? _dlnaSubscription;
  StreamSubscription? _dlnaPositionSubscription;
  CastV2Client? _castClient;
  StreamSubscription? _castMessageSubscription;
  StreamSubscription? _castStateSubscription;
  int? _chromecastMediaSessionId;
  RawDatagramSocket? _ssdpSocket;
  RawDatagramSocket? _mdnsSocket;
  Timer? _positionPollTimer;
  Timer? _discoveryTimer;
  Timer? _discoveryStopTimer;
  bool _discoveryActive = false;
  bool _finishedHandled = false;
  bool _dlnaNearEnd = false;
  bool lastTranscode = false;
  String lastTranscodeQuality = CastTranscoder.qualityFast;

  /// Hooks used by the player to keep local playback and the TV in sync.
  void Function()? onCastStarted;
  Future<void> Function()? onCastFinished;
  void Function(Duration position)? onCastStopped;

  bool get isCastingNow => isCasting.value && connectedDevice.value != null;

  void _markFinished(String source) {
    if (_finishedHandled) return;
    _finishedHandled = true;
    Logger.i('cast: playback finished ($source), advancing', 'CAST');
    final cb = onCastFinished;
    if (cb != null) unawaited(cb());
  }

  /// Starts (or restarts) device discovery. The first scan runs immediately,
  /// then retries every few seconds for a while because some renderers (e.g.
  /// the Philips Titan OS "Casting" Chromecast receiver) only start answering
  /// mDNS/SSDP once their casting app is open on the TV.
  Future<void> startDiscovery() async {
    _stopDiscoveryTimers();
    discoveredDevices.clear();
    isSearching.value = true;
    _discoveryActive = true;
    Logger.i('discovery: started (DLNA + Chromecast mDNS + SSDP/Roku)', 'CAST');

    await _runDiscoveryPass();

    _discoveryTimer = Timer.periodic(const Duration(seconds: 5), (_) {
      if (!_discoveryActive) return;
      _runDiscoveryPass();
    });
    // Keep scanning in the background for ~30s, then stop the periodic
    // retries but leave whatever was already found.
    _discoveryStopTimer = Timer(const Duration(seconds: 30), _stopDiscoveryTimers);
    isSearching.value = false;
  }

  Future<void> _runDiscoveryPass() async {
    await Future.wait([
      _startDlnaDiscovery(),
      _startChromecastDiscovery(),
      _startRokuAndSsdpDiscovery(),
    ]);
  }

  void _stopDiscoveryTimers() {
    _discoveryActive = false;
    _discoveryTimer?.cancel();
    _discoveryTimer = null;
    _discoveryStopTimer?.cancel();
    _discoveryStopTimer = null;
    if (isSearching.value) isSearching.value = false;
  }

  /// Adds a TV by its IP address. Tries common DLNA device-description ports
  /// first; if none respond, registers it as a Chromecast receiver (port 8009,
  /// the protocol the Titan OS "Casting" app exposes) so the user can still
  /// push content to a TV that mDNS/SSDP did not surface.
  Future<void> addManualDevice(String rawIp) async {
    final ip = rawIp.trim();
    if (ip.isEmpty) return;

    const dlnaPorts = [8200, 49152, 8080, 1900];
    for (final port in dlnaPorts) {
      try {
        final url = 'http://$ip:$port/description.xml';
        final resp = await http
            .get(Uri.parse(url))
            .timeout(const Duration(seconds: 1));
        if (resp.statusCode == 200 && resp.body.contains('root')) {
          await _resolveUpnpDevice(url, ip);
          return;
        }
      } catch (_) {}
    }

    final device = CastDevice(
      id: 'manual-cc-$ip-8009',
      name: 'TV ($ip)',
      host: ip,
      port: 8009,
      protocol: CastProtocol.chromecast,
    );
    _addDiscoveredDevice(device);
  }

  Future<void> _startDlnaDiscovery() async {
    try {
      _dlnaSubscription?.cancel();
      _dlnaManager?.stop();
      _dlnaManager = dlna_pkg.DLNAManager();
      final dm = await _dlnaManager!.start();

      _dlnaSubscription = dm.devices.stream.listen((deviceMap) {
        for (final entry in deviceMap.entries) {
          final dev = entry.value;
          final host = Uri.tryParse(dev.info.URLBase)?.host ?? dev.info.URLBase;
          final friendlyName = dev.info.friendlyName.isNotEmpty
              ? dev.info.friendlyName
              : 'Smart TV ($host)';

          final isRoku = friendlyName.toLowerCase().contains('roku') ||
              dev.info.deviceType.toLowerCase().contains('roku');

          final device = CastDevice(
            id: 'dlna-$host-${dev.info.friendlyName}',
            name: friendlyName,
            host: host,
            port: 1900,
            serviceUrl: dev.info.URLBase,
            protocol: isRoku ? CastProtocol.roku : CastProtocol.dlna,
            dlnaDevice: dev,
          );

          _addDiscoveredDevice(device);
        }
      });
    } catch (e) {
      Logger.w('discovery: DLNA failed: $e', 'CAST');
    }
  }

  Future<void> _startChromecastDiscovery() async {
    try {
      _mdnsSocket?.close();
      _mdnsSocket = await RawDatagramSocket.bind(InternetAddress.anyIPv4, 0);
      _mdnsSocket!.broadcastEnabled = true;

      final mdnsQuery = _buildMdnsQuery('_googlecast._tcp.local');
      _mdnsSocket!.send(mdnsQuery, InternetAddress('224.0.0.251'), 5353);

      _mdnsSocket!.listen((event) {
        if (event == RawSocketEvent.read) {
          final datagram = _mdnsSocket?.receive();
          if (datagram != null) {
            final host = datagram.address.address;
            final text = String.fromCharCodes(datagram.data);
            if (text.contains('googlecast') || text.contains('Chromecast') || text.contains('Google Cast')) {
              final friendlyName = _extractMdnsName(text, 'Chromecast ($host)');
              final device = CastDevice(
                id: 'chromecast-$host-8009',
                name: friendlyName,
                host: host,
                port: 8009,
                protocol: CastProtocol.chromecast,
              );
              _addDiscoveredDevice(device);
            }
          }
        }
      });
    } catch (e) {
      Logger.w('discovery: mDNS/Chromecast failed: $e', 'CAST');
    }
  }

  String _extractMdnsName(String raw, String defaultName) {
    final fnMatch = RegExp(r'fn=([^\x00-\x1f\r\n]+)').firstMatch(raw);
    if (fnMatch != null && fnMatch.group(1) != null) {
      final name = fnMatch.group(1)!.trim();
      if (name.isNotEmpty) return name;
    }
    final mdMatch = RegExp(r'md=([^\x00-\x1f\r\n]+)').firstMatch(raw);
    if (mdMatch != null && mdMatch.group(1) != null) {
      final model = mdMatch.group(1)!.trim();
      if (model.isNotEmpty) return model;
    }
    return defaultName;
  }

  List<int> _buildMdnsQuery(String serviceName) {
    final builder = BytesBuilder();
    builder.add([0x00, 0x00]);
    builder.add([0x00, 0x00]);
    builder.add([0x00, 0x01]);
    builder.add([0x00, 0x00]);
    builder.add([0x00, 0x00]);
    builder.add([0x00, 0x00]);

    for (final part in serviceName.split('.')) {
      final bytes = utf8.encode(part);
      builder.addByte(bytes.length);
      builder.add(bytes);
    }
    builder.addByte(0x00);
    builder.add([0x00, 0x0c]);
    builder.add([0x00, 0x01]);

    return builder.toBytes();
  }

  Future<void> _startRokuAndSsdpDiscovery() async {
    try {
      _ssdpSocket?.close();
      _ssdpSocket = await RawDatagramSocket.bind(InternetAddress.anyIPv4, 0);
      _ssdpSocket!.broadcastEnabled = true;

      const queries = [
        'M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: "ssdp:discover"\r\nMX: 3\r\nST: roku:ecp\r\n\r\n',
        'M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: "ssdp:discover"\r\nMX: 3\r\nST: urn:roku-com:device:player:1-0\r\n\r\n',
        'M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: "ssdp:discover"\r\nMX: 3\r\nST: urn:schemas-upnp-org:device:MediaRenderer:1\r\n\r\n',
        'M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: "ssdp:discover"\r\nMX: 3\r\nST: urn:schemas-upnp-org:service:AVTransport:1\r\n\r\n',
        'M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: "ssdp:discover"\r\nMX: 3\r\nST: urn:dial-multiscreen-org:service:dial:1\r\n\r\n',
        'M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: "ssdp:discover"\r\nMX: 3\r\nST: ssdp:all\r\n\r\n',
      ];

      for (final q in queries) {
        _ssdpSocket!.send(q.codeUnits, InternetAddress('239.255.255.250'), 1900);
      }

      _ssdpSocket!.listen((event) async {
        if (event == RawSocketEvent.read) {
          final datagram = _ssdpSocket?.receive();
          if (datagram != null) {
            final text = String.fromCharCodes(datagram.data);
            final host = datagram.address.address;

            if (text.contains('roku') || text.contains('Roku')) {
              await _resolveRokuDevice(host);
            } else if (text.contains('MediaRenderer') || text.contains('AVTransport')) {
              final locMatch = RegExp(r'LOCATION:\s*(http://[^\r\n]+)', caseSensitive: false).firstMatch(text);
              final locUrl = locMatch?.group(1)?.trim();
              if (locUrl != null) {
                await _resolveUpnpDevice(locUrl, host);
              }
            }
          }
        }
      });

      await Future.delayed(const Duration(seconds: 3));
    } catch (e) {
      Logger.w('discovery: SSDP/Roku failed: $e', 'CAST');
    }
  }

  Future<void> _resolveRokuDevice(String host) async {
    try {
      final resp = await http.get(Uri.parse('http://$host:8060/query/device-info')).timeout(const Duration(seconds: 2));
      String name = 'Roku ($host)';
      if (resp.statusCode == 200) {
        final doc = XmlDocument.parse(resp.body);
        final userDeviceName = doc.findAllElements('user-given-device-name').firstOrNull?.innerText;
        final modelName = doc.findAllElements('model-name').firstOrNull?.innerText;
        final friendly = doc.findAllElements('friendly-device-name').firstOrNull?.innerText;
        name = userDeviceName ?? friendly ?? modelName ?? 'Roku ($host)';
      }

      final device = CastDevice(
        id: 'roku-$host',
        name: name,
        host: host,
        port: 8060,
        protocol: CastProtocol.roku,
      );
      _addDiscoveredDevice(device);
    } catch (_) {
      final device = CastDevice(
        id: 'roku-$host',
        name: 'Roku ($host)',
        host: host,
        port: 8060,
        protocol: CastProtocol.roku,
      );
      _addDiscoveredDevice(device);
    }
  }

  Future<void> _resolveUpnpDevice(String locationUrl, String host) async {
    try {
      final resp = await http.get(Uri.parse(locationUrl)).timeout(const Duration(seconds: 2));
      if (resp.statusCode == 200) {
        final info = dlna_parser.DeviceInfoParser(resp.body).parse(Uri.parse(locationUrl));
        final dev = dlna_pkg.DLNADevice(info);
        final device = CastDevice(
          id: 'dlna-$host-${info.friendlyName}',
          name: info.friendlyName.isNotEmpty ? info.friendlyName : 'Smart TV ($host)',
          host: host,
          port: 1900,
          serviceUrl: locationUrl,
          protocol: CastProtocol.dlna,
          dlnaDevice: dev,
        );
        _addDiscoveredDevice(device);
      }
    } catch (e) {
      Logger.d('discovery: UPnP description at $locationUrl failed: $e', 'CAST');
    }
  }

  void _addDiscoveredDevice(CastDevice device) {
    final existingIndex = discoveredDevices.indexWhere((d) => d.host == device.host && d.protocol == device.protocol);
    if (existingIndex == -1) {
      discoveredDevices.add(device);
      Logger.i(
          'discovery: found ${device.protocol.name} "${device.name}" at ${device.host}:${device.port}',
          'CAST');
    } else {
      discoveredDevices[existingIndex] = device;
    }
  }

  Future<void> _castQueue = Future.value();

  /// Public entry point. Calls are queued: starting a new cast while another
  /// one is in progress would restart the proxy under the TV's feet.
  Future<bool> castMedia({
    required String videoUrl,
    Map<String, String>? headers,
    String? subtitleUrl,
    String? subtitleLabel,
    String? title,
    Duration? startPosition,
    required CastDevice device,
    bool transcode = false,
    String transcodeQuality = CastTranscoder.qualityFast,
  }) {
    final completer = Completer<bool>();
    _castQueue = _castQueue.then((_) async {
      final ok = await _castMediaInternal(
        videoUrl: videoUrl,
        headers: headers,
        subtitleUrl: subtitleUrl,
        subtitleLabel: subtitleLabel,
        title: title,
        startPosition: startPosition,
        device: device,
        transcode: transcode,
        transcodeQuality: transcodeQuality,
      );
      completer.complete(ok);
    }).catchError((_) {
      if (!completer.isCompleted) completer.complete(false);
    });
    return completer.future;
  }

  Future<bool> _castMediaInternal({
    required String videoUrl,
    Map<String, String>? headers,
    String? subtitleUrl,
    String? subtitleLabel,
    String? title,
    Duration? startPosition,
    required CastDevice device,
    bool transcode = false,
    String transcodeQuality = CastTranscoder.qualityFast,
  }) async {
    _finishedHandled = false;
    _dlnaNearEnd = false;
    try {
      // The proxy is always started: it either proxies the original stream
      // or (in transcode mode) serves the file ffmpeg is writing.
      final proxyUrl = await CastProxyServer.startProxy(
        originalUrl: videoUrl,
        headers: headers,
        subtitleUrl: subtitleUrl,
        subtitleLabel: subtitleLabel,
      );

      String mediaUrl = proxyUrl ?? videoUrl;
      String? subUrl = CastProxyServer.currentSubtitleUrl ?? subtitleUrl;
      // HLS is detected by the proxy from the stream content, not only by the
      // URL extension (see CastProxyServer.startProxy).
      final bool sourceIsHls = CastProxyServer.isHlsSource;
      String mediaMime = sourceIsHls
          ? 'application/vnd.apple.mpegurl'
          : CastProxyServer.guessVideoMime(videoUrl);
      final bool isHls = !transcode && sourceIsHls;
      Logger.i(
          'castMedia: device="${device.name}" protocol=${device.protocol.name} '
          'host=${device.host}:${device.port} source=${CastProxyServer.redactUrl(videoUrl)} '
          'hls=$sourceIsHls transcode=$transcode quality=$transcodeQuality mime=$mediaMime '
          'proxy=${proxyUrl ?? '-'}',
          'CAST');
      final mediaTitle = title ?? 'AnymeX Video';

      if (transcode) {
        // Re-encode on the fly to a TV-friendly H.264/AAC fragmented MP4.
        // This is what makes strict renderers (e.g. Philips Titan OS TVs)
        // accept HLS, HEVC, WebM or unusual audio codecs.
        final outPath = await CastTranscoder.startTranscode(
          sourceUrl: videoUrl,
          headers: headers,
          quality: transcodeQuality,
        );
        if (outPath == null) {
          castError.value =
              'Impossibile avviare la transcodifica. Riprova senza transcodifica.';
          AnymeXToast.show(message: castError.value!, duration: const Duration(seconds: 4));
          castError.value = null;
          return false;
        }
        mediaUrl = '${CastProxyServer.baseUrl}/transcoded.mp4';
        mediaMime = 'video/mp4';
        subUrl = null;
      }

      if (device.protocol == CastProtocol.chromecast) {
        await _castChromecast(
          device: device,
          mediaUrl: mediaUrl,
          mediaMime: mediaMime,
          subtitleUrl: subUrl,
          subtitleLabel: subtitleLabel,
          title: mediaTitle,
          isHls: isHls,
          startPosition: startPosition,
        );
      } else if (device.protocol == CastProtocol.dlna) {
        await _castDlna(
          device: device,
          mediaUrl: mediaUrl,
          mediaMime: mediaMime,
          subtitleUrl: subUrl,
          title: mediaTitle,
          isHls: isHls,
          startPosition: startPosition,
        );
      } else if (device.protocol == CastProtocol.roku) {
        await _castRoku(
          device: device,
          mediaUrl: mediaUrl,
          isHls: isHls,
        );
      }

      connectedDevice.value = device;
      isCasting.value = true;
      isPlaying.value = true;
      castPosition.value = startPosition ?? Duration.zero;
      lastTranscode = transcode;
      lastTranscodeQuality = transcodeQuality;
      Logger.i('cast: active on ${device.name}', 'CAST');
      onCastStarted?.call();

      return true;
    } catch (e, st) {
      Logger.e('castMedia failed on ${device.protocol.name} ${device.host}',
          error: e, stackTrace: st, loggerName: 'CAST');
      isCasting.value = false;
      connectedDevice.value = null;
      castError.value ??= 'Impossibile avviare il cast sulla TV';
      AnymeXToast.show(message: castError.value!, duration: const Duration(seconds: 4));
      castError.value = null;
      return false;
    }
  }

  Future<void> _castChromecast({
    required CastDevice device,
    required String mediaUrl,
    required String mediaMime,
    String? subtitleUrl,
    String? subtitleLabel,
    required String title,
    required bool isHls,
    Duration? startPosition,
  }) async {
    await _cleanupChromecast();

    final client = await CastV2Client.connect(device.host, device.port);
    _castClient = client;
    Logger.i('chromecast: connected to ${device.host}:${device.port}', 'CAST');

    _castStateSubscription = client.stateStream.listen((connected) {
      if (!connected) {
        stopCasting();
      }
    });

    _castMessageSubscription = client.messageStream.listen((msg) {
      if (msg['type'] == 'MEDIA_STATUS') {
        final statuses = msg['status'] as List<dynamic>?;
        if (statuses != null && statuses.isNotEmpty) {
          final first = statuses.first as Map<String, dynamic>;
          _chromecastMediaSessionId = first['mediaSessionId'] as int?;
          final stateStr = first['playerState'] as String?;
          if (stateStr != null) {
            isPlaying.value = stateStr == 'PLAYING' || stateStr == 'BUFFERING';
          }
          if (stateStr == 'IDLE' && first['idleReason'] == 'FINISHED') {
            _markFinished('chromecast');
          }
          final currentSec = (first['currentTime'] as num?)?.toDouble();
          if (currentSec != null) {
            castPosition.value = Duration(milliseconds: (currentSec * 1000).round());
          }
          final mediaInfo = first['media'] as Map<String, dynamic>?;
          final durationSec = (mediaInfo?['duration'] as num?)?.toDouble();
          if (durationSec != null && durationSec > 0) {
            castDuration.value = Duration(milliseconds: (durationSec * 1000).round());
          }
        }
      }
    });

    client.sendMessage(
      namespace: CastV2Client.kNamespaceReceiver,
      payload: {
        'type': 'LAUNCH',
        'appId': 'CC1AD845',
        'requestId': 1,
      },
    );

    // Wait until the TV actually confirms the receiver app is running.
    // Sending LOAD too early makes most receivers drop it silently
    // ("connected but nothing happens on TV").
    final launched = await client.waitForApp('CC1AD845');
    Logger.i('chromecast: receiver app launched=$launched', 'CAST');
    if (!launched) {
      // Give slow receivers one last chance before giving up.
      await Future.delayed(const Duration(milliseconds: 800));
    }

    final tracks = <Map<String, dynamic>>[];
    final activeTrackIds = <int>[];
    if (subtitleUrl != null && subtitleUrl.isNotEmpty) {
      tracks.add({
        'trackId': 1,
        'type': 'TEXT',
        'trackContentId': subtitleUrl,
        'trackContentType': 'text/vtt',
        'name': subtitleLabel ?? 'English',
        'language': 'en-US',
        'subtype': 'SUBTITLES',
      });
      activeTrackIds.add(1);
    }

    final startSeconds = (startPosition?.inMilliseconds ?? 0) / 1000.0;

    Map<String, dynamic> buildLoadPayload() => {
          'type': 'LOAD',
          'autoPlay': true,
          'currentTime': startSeconds,
          'media': {
            'contentId': mediaUrl,
            'contentType': isHls ? 'application/x-mpegURL' : mediaMime,
            'streamType': 'BUFFERED',
            'metadata': {
              'type': 0,
              'metadataType': 0,
              'title': title,
            },
            if (tracks.isNotEmpty) 'tracks': tracks,
          },
          if (activeTrackIds.isNotEmpty) 'activeTrackIds': activeTrackIds,
        };

    var loaded = await _sendLoadAndWaitForAck(client, buildLoadPayload());
    Logger.i('chromecast: LOAD attempt 1 acked=$loaded contentType=${isHls ? 'application/x-mpegURL' : mediaMime}', 'CAST');
    if (!loaded) {
      // Single retry: some receivers race between the virtual connection and
      // the first LOAD message.
      await Future.delayed(const Duration(milliseconds: 600));
      loaded = await _sendLoadAndWaitForAck(client, buildLoadPayload());
      Logger.i('chromecast: LOAD attempt 2 acked=$loaded', 'CAST');
    }

    if (!loaded) {
      castError.value = launched
          ? 'La TV ha rifiutato il video: formato non supportato o URL non raggiungibile dalla TV.'
          : 'La TV non ha avviato il ricevitore Cast. Prova la modalità DLNA.';
      throw Exception(castError.value);
    }
  }

  Future<bool> _sendLoadAndWaitForAck(
    CastV2Client client,
    Map<String, dynamic> payload,
  ) async {
    final ack = Completer<bool>();
    late final StreamSubscription sub;
    sub = client.messageStream.listen((msg) {
      final type = msg['type'] as String?;
      if (type != null && type != 'MEDIA_STATUS') {
        final raw = msg.toString();
        Logger.i('chromecast msg: $type ${raw.length > 300 ? raw.substring(0, 300) : raw}', 'CAST');
      }
      if (type == 'LOAD_FAILED' || type == 'INVALID_REQUEST') {
        if (!ack.isCompleted) ack.complete(false);
      } else if (type == 'MEDIA_STATUS') {
        final statuses = msg['status'] as List<dynamic>?;
        if (statuses != null && statuses.isNotEmpty && !ack.isCompleted) {
          ack.complete(true);
        }
      }
    });
    try {
      client.sendMessage(namespace: CastV2Client.kNamespaceMedia, payload: payload);
      return await ack.future.timeout(const Duration(seconds: 12), onTimeout: () => false);
    } finally {
      sub.cancel();
    }
  }

  /// Runs a UPnP action with backoff. Renderers (e.g. Titan OS TVs) often drop
  /// a SOAP connection that is reused too soon, so a retry after a short pause
  /// on a fresh connection succeeds.
  Future<T> _withDlnaRetry<T>(
    String label,
    Future<T> Function() action, {
    int attempts = 4,
  }) async {
    Object? lastError;
    for (var i = 1; i <= attempts; i++) {
      try {
        return await action();
      } catch (e) {
        lastError = e;
        Logger.w('dlna: $label attempt $i/$attempts failed: $e', 'CAST');
        if (i < attempts) {
          await Future.delayed(Duration(milliseconds: 600 * i));
        }
      }
    }
    throw lastError ?? Exception('dlna: $label failed');
  }

  Future<void> _castDlna({
    required CastDevice device,
    required String mediaUrl,
    required String mediaMime,
    String? subtitleUrl,
    required String title,
    required bool isHls,
    Duration? startPosition,
  }) async {
    final dev = device.dlnaDevice;
    if (dev == null) return;

    Logger.i('dlna: SetAVTransportURI uri=${CastProxyServer.redactUrl(mediaUrl)} mime=$mediaMime', 'CAST');
    // Best-effort stop so strict renderers (e.g. Titan OS 3) accept a new URI.
    try {
      await dev.stop();
    } catch (e) {
      Logger.d('dlna: stop before cast failed (ignored): $e', 'CAST');
    }
    await Future.delayed(const Duration(milliseconds: 500));

    String buildEnvelope(String metadata) =>
        '<?xml version="1.0" encoding="utf-8"?>\n'
        '<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/">\n'
        '  <s:Body>\n'
        '    <u:SetAVTransportURI xmlns:u="urn:schemas-upnp-org:service:AVTransport:1">\n'
        '      <InstanceID>0</InstanceID>\n'
        '      <CurrentURI>${_xmlEscape(mediaUrl)}</CurrentURI>\n'
        '      <CurrentURIMetaData>${_xmlEscape(metadata)}</CurrentURIMetaData>\n'
        '    </u:SetAVTransportURI>\n'
        '  </s:Body>\n'
        '</s:Envelope>';

    final fullDidl = _buildDlnaDidlMetadata(
      mediaUrl: mediaUrl,
      mediaMime: mediaMime,
      subtitleUrl: subtitleUrl,
      title: title,
      isHls: isHls,
    );

    var setOk = false;
    try {
      await _withDlnaRetry('SetAVTransportURI(full)', () =>
          dev.request('SetAVTransportURI', utf8.encode(buildEnvelope(fullDidl))));
      setOk = true;
    } catch (e) {
      Logger.w('dlna: full DIDL gave up: $e - trying minimal DIDL', 'CAST');
    }

    if (!setOk) {
      final minimalDidl = _buildDlnaDidlMetadata(
        mediaUrl: mediaUrl,
        mediaMime: mediaMime,
        subtitleUrl: null,
        title: title,
        isHls: isHls,
        minimal: true,
      );
      try {
        await _withDlnaRetry('SetAVTransportURI(minimal)', () =>
            dev.request('SetAVTransportURI', utf8.encode(buildEnvelope(minimalDidl))));
        setOk = true;
      } catch (e) {
        Logger.w('dlna: minimal DIDL gave up: $e - falling back to setUrl', 'CAST');
      }
    }

    if (!setOk) {
      await dev.setUrl(
        mediaUrl,
        title: title,
        type: isHls ? dlna_parser.VideoMime.hls : dlna_parser.VideoMime.mp4,
      );
    }

    await Future.delayed(const Duration(milliseconds: 300));
    await _withDlnaRetry('Play', () => dev.play());

    if (startPosition != null && startPosition > Duration.zero) {
      final posStr = _formatDuration(startPosition);
      try {
        await dev.seek(posStr);
      } catch (e) {
        Logger.w('dlna: initial seek failed (ignored): $e', 'CAST');
      }
    }

    _startDlnaPositionTracking(dev);
  }

  String _buildDlnaDidlMetadata({
    required String mediaUrl,
    required String mediaMime,
    String? subtitleUrl,
    required String title,
    required bool isHls,
    bool minimal = false,
  }) {
    final protocolInfo = isHls
        ? 'http-get:*:application/vnd.apple.mpegurl:DLNA.ORG_OP=01;DLNA.ORG_CI=0;DLNA.ORG_FLAGS=01500000000000000000000000000000'
        : 'http-get:*:$mediaMime:DLNA.ORG_OP=01;DLNA.ORG_CI=0;DLNA.ORG_FLAGS=01700000000000000000000000000000';

    if (minimal) {
      return '<DIDL-Lite xmlns="urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/" '
          'xmlns:dc="http://purl.org/dc/elements/1.1/" '
          'xmlns:upnp="urn:schemas-upnp-org:metadata-1-0/upnp/" '
          'xmlns:dlna="urn:schemas-dlna-org:metadata-1-0/">\n'
          '  <item id="1" parentID="0" restricted="1">\n'
          '    <dc:title>${_xmlEscape(title)}</dc:title>\n'
          '    <upnp:class>object.item.videoItem</upnp:class>\n'
          '    <res protocolInfo="$protocolInfo">${_xmlEscape(mediaUrl)}</res>\n'
          '  </item>\n'
          '</DIDL-Lite>';
    }

    final subTag = (subtitleUrl != null && subtitleUrl.isNotEmpty)
        ? '<res protocolInfo="http-get:*:text/vtt:*">${_xmlEscape(subtitleUrl)}</res>\n'
          '<res protocolInfo="http-get:*:text/srt:*">${_xmlEscape(subtitleUrl)}</res>\n'
          '<sec:CaptionInfo xmlns:sec="http://www.sec.co.kr/" sec:type="vtt">${_xmlEscape(subtitleUrl)}</sec:CaptionInfo>\n'
          '<sec:CaptionInfoEx xmlns:sec="http://www.sec.co.kr/" sec:type="vtt">${_xmlEscape(subtitleUrl)}</sec:CaptionInfoEx>'
        : '';

    return '<DIDL-Lite xmlns="urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/" '
        'xmlns:dc="http://purl.org/dc/elements/1.1/" '
        'xmlns:upnp="urn:schemas-upnp-org:metadata-1-0/upnp/" '
        'xmlns:dlna="urn:schemas-dlna-org:metadata-1-0/" '
        'xmlns:sec="http://www.sec.co.kr/">\n'
        '  <item id="1" parentID="0" restricted="1">\n'
        '    <dc:title>${_xmlEscape(title)}</dc:title>\n'
        '    <upnp:class>object.item.videoItem</upnp:class>\n'
        '    <res protocolInfo="$protocolInfo">${_xmlEscape(mediaUrl)}</res>\n'
        '    $subTag\n'
        '  </item>\n'
        '</DIDL-Lite>';
  }

  String _xmlEscape(String input) {
    return input
        .replaceAll('&', '&amp;')
        .replaceAll('<', '&lt;')
        .replaceAll('>', '&gt;')
        .replaceAll('"', '&quot;')
        .replaceAll("'", '&apos;');
  }

  void _startDlnaPositionTracking(dlna_pkg.DLNADevice dev) {
    _cleanupDlnaTracking();
    _activeDlnaDevice = dev;
    dev.positionPoller.start();
    _dlnaPositionSubscription = dev.currPosition.stream.listen((pos) {
      if (pos.RelTimeInt > 0) {
        castPosition.value = Duration(seconds: pos.RelTimeInt);
      }
      if (pos.TrackDurationInt > 0) {
        castDuration.value = Duration(seconds: pos.TrackDurationInt);
      }
      // DLNA has no "finished" event: detect the end by position. Renderers
      // often reset the position to 0 once the file ends, so a reset after
      // reaching the end also counts as finished.
      final dur = castDuration.value;
      if (dur > Duration.zero) {
        if (castPosition.value >= dur - const Duration(seconds: 5)) {
          _dlnaNearEnd = true;
        }
        final resetAfterEnd = _dlnaNearEnd && pos.RelTimeInt <= 1;
        if (castPosition.value >= dur - const Duration(seconds: 3) ||
            resetAfterEnd) {
          _markFinished('dlna');
        }
      }
    });
  }

  void _cleanupDlnaTracking() {
    _dlnaPositionSubscription?.cancel();
    _dlnaPositionSubscription = null;
    try {
      _activeDlnaDevice?.positionPoller.stop();
    } catch (_) {}
    _activeDlnaDevice = null;
  }

  Future<void> _castRoku({
    required CastDevice device,
    required String mediaUrl,
    required bool isHls,
  }) async {
    final format = isHls ? 'hls' : 'mp4';
    final launchUrl = 'http://${device.host}:${device.port}/launch/15985?u=${Uri.encodeComponent(mediaUrl)}&videoFormat=$format&t=v';
    try {
      await http.post(Uri.parse(launchUrl));
    } catch (_) {
      final inputUrl = 'http://${device.host}:${device.port}/input/15985?u=${Uri.encodeComponent(mediaUrl)}&videoFormat=$format&t=v';
      await http.post(Uri.parse(inputUrl));
    }

    _startSimulatedPositionTracking();
  }

  void _startSimulatedPositionTracking() {
    _positionPollTimer?.cancel();
    _positionPollTimer = Timer.periodic(const Duration(seconds: 1), (timer) {
      if (isCasting.value && isPlaying.value) {
        castPosition.value += const Duration(seconds: 1);
      }
    });
  }

  Future<void> play() async {
    isPlaying.value = true;
    final device = connectedDevice.value;
    if (device == null) return;

    if (device.protocol == CastProtocol.chromecast && _castClient != null) {
      _castClient!.sendMessage(
        namespace: CastV2Client.kNamespaceMedia,
        payload: {
          'type': 'PLAY',
          if (_chromecastMediaSessionId != null) 'mediaSessionId': _chromecastMediaSessionId,
          'requestId': 10,
        },
      );
    } else if (device.protocol == CastProtocol.dlna && device.dlnaDevice != null) {
      await device.dlnaDevice!.play();
    } else if (device.protocol == CastProtocol.roku) {
      await http.post(Uri.parse('http://${device.host}:${device.port}/keypress/Play'));
    }
  }

  Future<void> pause() async {
    isPlaying.value = false;
    final device = connectedDevice.value;
    if (device == null) return;

    if (device.protocol == CastProtocol.chromecast && _castClient != null) {
      _castClient!.sendMessage(
        namespace: CastV2Client.kNamespaceMedia,
        payload: {
          'type': 'PAUSE',
          if (_chromecastMediaSessionId != null) 'mediaSessionId': _chromecastMediaSessionId,
          'requestId': 11,
        },
      );
    } else if (device.protocol == CastProtocol.dlna && device.dlnaDevice != null) {
      await device.dlnaDevice!.pause();
    } else if (device.protocol == CastProtocol.roku) {
      await http.post(Uri.parse('http://${device.host}:${device.port}/keypress/Play'));
    }
  }

  Future<void> seek(Duration position) async {
    castPosition.value = position;
    final device = connectedDevice.value;
    if (device == null) return;

    if (device.protocol == CastProtocol.chromecast && _castClient != null) {
      _castClient!.sendMessage(
        namespace: CastV2Client.kNamespaceMedia,
        payload: {
          'type': 'SEEK',
          'currentTime': position.inMilliseconds / 1000.0,
          if (_chromecastMediaSessionId != null) 'mediaSessionId': _chromecastMediaSessionId,
          'requestId': 12,
        },
      );
    } else if (device.protocol == CastProtocol.dlna && device.dlnaDevice != null) {
      final posStr = _formatDuration(position);
      await device.dlnaDevice!.seek(posStr);
    }
  }

  Future<void> seekRelative(int seconds) async {
    final target = castPosition.value + Duration(seconds: seconds);
    final maxDur = castDuration.value;
    final Duration clamped;
    if (maxDur > Duration.zero && target > maxDur) {
      clamped = maxDur;
    } else if (target < Duration.zero) {
      clamped = Duration.zero;
    } else {
      clamped = target;
    }
    await seek(clamped);
  }

  String _formatDuration(Duration d) {
    final h = d.inHours;
    final m = d.inMinutes.remainder(60);
    final s = d.inSeconds.remainder(60);
    return '${h.toString().padLeft(2, '0')}:${m.toString().padLeft(2, '0')}:${s.toString().padLeft(2, '0')}';
  }

  Future<void> stopCasting() async {
    final device = connectedDevice.value;
    Logger.i('stopCasting: protocol=${device?.protocol.name ?? '-'}', 'CAST');
    final lastPosition = castPosition.value;
    if (device != null) {
      if (device.protocol == CastProtocol.chromecast && _castClient != null) {
        try {
          _castClient!.sendMessage(
            namespace: CastV2Client.kNamespaceMedia,
            payload: {
              'type': 'STOP',
              if (_chromecastMediaSessionId != null) 'mediaSessionId': _chromecastMediaSessionId,
              'requestId': 99,
            },
          );
        } catch (_) {}
      } else if (device.protocol == CastProtocol.dlna && device.dlnaDevice != null) {
        try {
          await device.dlnaDevice!.stop();
        } catch (_) {}
      } else if (device.protocol == CastProtocol.roku) {
        try {
          await http.post(Uri.parse('http://${device.host}:${device.port}/keypress/Home'));
        } catch (_) {}
      }
    }

    _cleanupDlnaTracking();
    await _cleanupChromecast();
    _positionPollTimer?.cancel();
    await CastTranscoder.stopTranscode();
    await CastProxyServer.stopProxy();

    connectedDevice.value = null;
    isCasting.value = false;
    castPosition.value = Duration.zero;
    castDuration.value = Duration.zero;
    onCastStopped?.call(lastPosition);
  }

  Future<void> _cleanupChromecast() async {
    _castMessageSubscription?.cancel();
    _castStateSubscription?.cancel();
    if (_castClient != null) {
      try {
        await _castClient!.close();
      } catch (_) {}
      _castClient = null;
    }
    _chromecastMediaSessionId = null;
  }

  @override
  void onClose() {
    _stopDiscoveryTimers();
    _cleanupDlnaTracking();
    _dlnaSubscription?.cancel();
    _dlnaManager?.stop();
    _ssdpSocket?.close();
    _mdnsSocket?.close();
    stopCasting();
    super.onClose();
  }
}

