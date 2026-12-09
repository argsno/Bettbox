import 'dart:convert';
import 'dart:typed_data';

import 'package:bett_box/models/models.dart';

/// 按响应标记判定，不解析本地化文案：YouTube Music 的不可用页是 200 且台词随
/// `hl` 变形，只有 JSON 里语言无关的标记能稳定区分。
///
/// 返回 null 表示这次响应不是答案（接口改版、4xx、空体），调用方应回落到页面法。
MediaUnlockStatus? innerTubeStatusFromBody(
  String body, {
  required List<String> blockedMarkers,
  required List<String> usableMarkers,
}) {
  if (body.isEmpty) return null;
  if (blockedMarkers.any(body.contains)) return MediaUnlockStatus.blocked;
  if (usableMarkers.any(body.contains)) return MediaUnlockStatus.unlocked;
  return null;
}

/// 从 InnerTube 的 `visitorData` 里取国家码：protobuf 外层字段 6 是嵌套消息，
/// 其字段 1 为两位国家码。非公开格式，只用于面板展示，判定不依赖它。
String? decodeVisitorCountry(String? visitorData) {
  if (visitorData == null || visitorData.isEmpty) return null;
  final Uint8List bytes;
  try {
    final normalized = base64Url.normalize(Uri.decodeComponent(visitorData));
    bytes = base64Url.decode(normalized);
  } catch (_) {
    return null;
  }

  var offset = 0;
  int? readVarint() {
    var result = 0;
    var shift = 0;
    while (offset < bytes.length) {
      final byte = bytes[offset++];
      result |= (byte & 0x7f) << shift;
      if (byte & 0x80 == 0) return result;
      shift += 7;
      if (shift > 49) return null;
    }
    return null;
  }

  while (offset < bytes.length) {
    final key = readVarint();
    if (key == null) return null;
    final field = key >> 3;
    final wire = key & 0x7;
    if (wire == 0) {
      if (readVarint() == null) return null;
      continue;
    }
    if (wire != 2) return null;
    final length = readVarint();
    if (length == null || offset + length > bytes.length) return null;
    final value = bytes.sublist(offset, offset + length);
    offset += length;
    if (field == 6 && value.length >= 4 && value[0] == 0x0a && value[1] == 0x02) {
      final code = String.fromCharCodes(value.sublist(2, 4));
      if (RegExp(r'^[A-Z]{2}$').hasMatch(code)) return code;
    }
  }
  return null;
}
