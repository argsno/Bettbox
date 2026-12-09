import 'dart:io';

import 'package:bett_box/common/common.dart';
import 'package:bett_box/models/models.dart';
import 'package:flutter_test/flutter_test.dart';

/// Live check of the panel probe through a real proxy. Opt-in on purpose: it
/// needs a reachable mixed-port and returns whatever the current egress is, so
/// it must not gate CI.
///
///   flutter test test/common/media_unlock_live_test.dart \
///     --dart-define=BETTBOX_LIVE_PROXY=127.0.0.1:7890
void main() {
  const defineProxy = String.fromEnvironment('BETTBOX_LIVE_PROXY');
  final proxy = defineProxy.isNotEmpty
      ? defineProxy
      : Platform.environment['BETTBOX_LIVE_PROXY'] ?? '';
  final skip = proxy.isEmpty
      ? 'set BETTBOX_LIVE_PROXY (e.g. 127.0.0.1:7890) to run the live probe'
      : null;

  test('YouTube Music probe is decidable through the live proxy', () async {
    final checker = MediaUnlockChecker(proxy: 'PROXY $proxy');
    final result = await checker.checkPlatform(MediaPlatform.youtubemusic);
    // The egress decides between unlocked and blocked; both are answers, only
    // "failed" means the probe itself broke.
    expect(result.status, isNot(MediaUnlockStatus.failed));
    expect(result.latency, lessThan(20 * 1000));
    // ignore: avoid_print
    print(
      'YouTube Music: ${result.status.name} region=${result.region} '
      'latency=${result.latency}ms',
    );
  }, timeout: const Timeout(Duration(seconds: 40)), skip: skip);
}
