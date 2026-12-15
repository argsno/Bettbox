part of '../media_unlock_checker.dart';

extension MediaUnlockCheckerStreaming on MediaUnlockChecker {
  Future<MediaUnlockResult> checkNetflix() async {
    final sw = Stopwatch()..start();
    final dio = _createDio(followRedirects: false);
    try {
      final res1 = await dio.get<ResponseBody>(
        'https://www.netflix.com/title/70143836',
        options: Options(
          responseType: ResponseType.stream,
          receiveTimeout: const Duration(seconds: 4),
          sendTimeout: const Duration(seconds: 4),
        ),
      );
      final loc1 = res1.headers.value('location') ?? '';
      final regionMatch = RegExp(
        r'netflix\.com/([a-z]{2})(?:-[a-z]{2})?/title/',
      ).firstMatch(loc1);
      final MediaUnlockStatus status;
      String? region = regionMatch?.group(1)?.toUpperCase();

      if ((res1.statusCode == 301 || res1.statusCode == 302) &&
          loc1.contains('/title/70143836')) {
        status = MediaUnlockStatus.unlocked;
      } else if (res1.statusCode == 200) {
        status = MediaUnlockStatus.unlocked;
      } else {
        final res2 = await dio.get<ResponseBody>(
          'https://www.netflix.com/title/81280792',
          options: Options(
            responseType: ResponseType.stream,
            receiveTimeout: const Duration(seconds: 4),
            sendTimeout: const Duration(seconds: 4),
          ),
        );
        final loc2 = res2.headers.value('location') ?? '';
        final regionMatch2 = RegExp(
          r'netflix\.com/([a-z]{2})(?:-[a-z]{2})?/title/',
        ).firstMatch(loc2);
        region = regionMatch2?.group(1)?.toUpperCase() ?? region;
        if ((res2.statusCode == 301 || res2.statusCode == 302) &&
            loc2.contains('/title/81280792')) {
          status = MediaUnlockStatus.limited;
        } else {
          status = MediaUnlockStatus.blocked;
        }
      }
      return MediaUnlockResult(
        platform: MediaPlatform.netflix,
        status: status,
        region: region,
        latency: sw.elapsedMilliseconds,
      );
    } catch (_) {
      return MediaUnlockResult(
        platform: MediaPlatform.netflix,
        status: MediaUnlockStatus.failed,
        latency: sw.elapsedMilliseconds,
      );
    } finally {
      dio.close(force: true);
    }
  }

  Future<MediaUnlockResult> checkDisney() async {
    final sw = Stopwatch()..start();
    final dio = _createDio(followRedirects: true);
    try {
      final res = await dio.head<void>(
        'https://www.disneyplus.com/',
        options: Options(
          receiveTimeout: const Duration(seconds: 4),
          sendTimeout: const Duration(seconds: 4),
        ),
      );
      final loc =
          res.headers.value('physical-location') ?? res.headers.value('region');
      final region = (loc != null && loc.isNotEmpty) ? loc.toUpperCase() : null;
      final MediaUnlockStatus status;

      if (res.statusCode == 200) {
        final uriStr = res.realUri.toString();
        status = uriStr.contains('unavailable')
            ? MediaUnlockStatus.blocked
            : MediaUnlockStatus.unlocked;
      } else {
        status = MediaUnlockStatus.blocked;
      }
      return MediaUnlockResult(
        platform: MediaPlatform.disney,
        status: status,
        region: region,
        latency: sw.elapsedMilliseconds,
      );
    } catch (_) {
      return MediaUnlockResult(
        platform: MediaPlatform.disney,
        status: MediaUnlockStatus.failed,
        latency: sw.elapsedMilliseconds,
      );
    } finally {
      dio.close(force: true);
    }
  }

  Future<MediaUnlockResult> _checkInnerTube(
    MediaPlatform platform,
    InnerTubeProbe probe,
  ) async {
    final sw = Stopwatch()..start();
    final result = await _tryInnerTube(platform, probe, sw);
    if (result != null) return result;
    final fallback = probe.fallback;
    if (fallback == null) {
      return MediaUnlockResult(
        platform: platform,
        status: MediaUnlockStatus.failed,
        latency: sw.elapsedMilliseconds,
      );
    }
    // 接口改版（400/404）或响应不是 JSON 时回落到页面法，别把改版当成「被挡」；
    // 连接失败不走兜底，否则一个死节点要等两倍超时。
    final fallbackResult = await _checkHtmlRegionPage(platform, fallback);
    return MediaUnlockResult(
      platform: platform,
      status: fallbackResult.status,
      region: fallbackResult.region,
      latency: sw.elapsedMilliseconds + (fallbackResult.latency ?? 0),
    );
  }

  Future<MediaUnlockResult?> _tryInnerTube(
    MediaPlatform platform,
    InnerTubeProbe probe,
    Stopwatch sw,
  ) async {
    final dio = _createDio();
    try {
      final res = await dio.post<ResponseBody>(
        'https://${probe.host}${probe.path}',
        data: probe.requestBody,
        options: Options(
          responseType: ResponseType.stream,
          receiveTimeout: const Duration(seconds: 6),
          sendTimeout: const Duration(seconds: 6),
          headers: {
            'content-type': 'application/json',
            'origin': 'https://music.youtube.com',
            'x-youtube-client-name': '67',
          },
        ),
      );
      final chunks = <int>[];
      if (res.data case final data?) {
        try {
          await for (final chunk in data.stream) {
            chunks.addAll(chunk);
            if (chunks.length >= probe.maxBody) break;
          }
        } catch (_) {}
      }
      final body = utf8.decode(chunks, allowMalformed: true);
      final status = innerTubeStatusFromBody(
        body,
        blockedMarkers: probe.blockedMarkers,
        usableMarkers: probe.usableMarkers,
      );
      if (status == null) return null;
      final visitor = RegExp(r'"visitorData"\s*:\s*"([^"]+)"')
          .firstMatch(body)
          ?.group(1);
      final rawRegion = decodeVisitorCountry(visitor);
      return MediaUnlockResult(
        platform: platform,
        status: status,
        region: rawRegion != null ? utils.normalizeRegion(rawRegion) : null,
        latency: sw.elapsedMilliseconds,
      );
    } catch (_) {
      // 连接失败是这次探测的答案（节点不通），不要再用页面法重试一遍。
      return MediaUnlockResult(
        platform: platform,
        status: MediaUnlockStatus.failed,
        latency: sw.elapsedMilliseconds,
      );
    } finally {
      dio.close(force: true);
    }
  }

  Future<MediaUnlockResult> checkSpotify() async {
    final sw = Stopwatch()..start();
    final dio = _createDio(followRedirects: true);
    try {
      final res = await dio.get<ResponseBody>(
        'https://www.spotify.com/signup',
        options: Options(
          responseType: ResponseType.stream,
          receiveTimeout: const Duration(seconds: 4),
          sendTimeout: const Duration(seconds: 4),
        ),
      );
      final finalUrl = res.realUri.toString();
      final pathMatch = RegExp(r'spotify\.com/([a-z]{2})(?:-[a-z]{2})?/')
          .firstMatch(finalUrl);
      String? rawRegion = pathMatch?.group(1)?.toUpperCase();

      if (rawRegion == null) {
        final responseBody = res.data;
        final chunks = <int>[];
        if (responseBody != null) {
          try {
            await for (final chunk in responseBody.stream) {
              chunks.addAll(chunk);
              if (chunks.length >= 48 * 1024) break;
              final currentStr = utf8.decode(chunks, allowMalformed: true);
              if (currentStr.contains('geoCountry')) break;
            }
          } catch (_) {}
        }
        final body = utf8.decode(chunks, allowMalformed: true);
        final geoMatch = RegExp(r'geoCountry"?\s*:\s*"([A-Z]{2})"')
            .firstMatch(body);
        rawRegion = geoMatch?.group(1);
      }

      final region = rawRegion != null
          ? utils.normalizeRegion(rawRegion)
          : null;
      final MediaUnlockStatus status;
      if (finalUrl.contains('why-not-available')) {
        status = MediaUnlockStatus.blocked;
      } else if (finalUrl.contains('signup') &&
          (res.statusCode == 200 || (res.statusCode ?? 0) < 400)) {
        status = MediaUnlockStatus.unlocked;
      } else if (res.statusCode == 403 || res.statusCode == 429) {
        status = MediaUnlockStatus.blocked;
      } else {
        status = (res.statusCode ?? 0) < 400
            ? MediaUnlockStatus.unlocked
            : MediaUnlockStatus.blocked;
      }

      return MediaUnlockResult(
        platform: MediaPlatform.spotify,
        status: status,
        region: region,
        latency: sw.elapsedMilliseconds,
      );
    } catch (_) {
      return MediaUnlockResult(
        platform: MediaPlatform.spotify,
        status: MediaUnlockStatus.failed,
        latency: sw.elapsedMilliseconds,
      );
    } finally {
      dio.close(force: true);
    }
  }

  Future<MediaUnlockResult> checkTikTok() async {
    final sw = Stopwatch()..start();
    final dio = _createDio(followRedirects: true);
    try {
      Response<dynamic>? res;
      try {
        final r1 = await dio.head<dynamic>(
          'https://perfops1.byteperf.com/500b-bench.jpg',
        );
        if (r1.statusCode == 200) {
          res = r1;
        } else {
          res = await dio.head<dynamic>(
            'https://perfops2.byteperf.com/500b-bench.jpg',
          );
        }
      } catch (_) {
        res = await dio.head<dynamic>(
          'https://perfops2.byteperf.com/500b-bench.jpg',
        );
      }

      final statusCode = res.statusCode ?? 0;
      final via = res.headers.value('via') ?? '';
      final cinfo =
          res.headers.value('x-response-cinfo') ??
          res.headers.value('x-request-ip') ??
          '';
      final viaMatch = RegExp(
        r'oversea-([A-Z]{2})-',
        caseSensitive: false,
      ).firstMatch(via);
      final cinfoMatch = RegExp(r'\b([A-Z]{2})\b')
          .firstMatch(cinfo.replaceAll(RegExp(r'\d+\.\d+\.\d+\.\d+'), ''));
      final rawRegion = viaMatch?.group(1) ?? cinfoMatch?.group(1);
      final region = rawRegion != null
          ? utils.normalizeRegion(rawRegion)
          : null;
      final isSuccess = statusCode >= 200 && statusCode < 400;
      return MediaUnlockResult(
        platform: MediaPlatform.tiktok,
        status: isSuccess
            ? MediaUnlockStatus.unlocked
            : MediaUnlockStatus.blocked,
        region: region,
        latency: sw.elapsedMilliseconds,
      );
    } catch (_) {
      return MediaUnlockResult(
        platform: MediaPlatform.tiktok,
        status: MediaUnlockStatus.failed,
        latency: sw.elapsedMilliseconds,
      );
    } finally {
      dio.close(force: true);
    }
  }
}
