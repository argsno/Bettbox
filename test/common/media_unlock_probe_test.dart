import 'package:bett_box/common/media_unlock_probe.dart';
import 'package:bett_box/models/models.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  group('innerTubeStatusFromBody', () {
    const blocked = ['MUSIC_UNAVAILABLE'];
    const usable = ['singleColumnBrowseResultsRenderer'];

    test('refusal payload is blocked without reading the localized copy', () {
      const body = '{"contents":{"singleColumnBrowseResultsRenderer":'
          '{"tabs":[{"tabRenderer":{"content":{"sectionListRenderer":'
          '{"contents":[{"itemSectionRenderer":{"contents":['
          '{"messageRenderer":{"text":{"runs":[{"text":"你所在的国家/地区还不能使用 '
          'YouTube Music，不过你可以试试 YouTube 应用"}]},'
          '"icon":{"iconType":"MUSIC_UNAVAILABLE"}}}]}}]}}}}]}},'
          '"responseContext":{"visitorData":"Cgt4bXk4c0FhS1dpSSiv-N_YBjIKCgJDThIEGgAgTA%3D%3D"}}';
      expect(
        innerTubeStatusFromBody(
          body,
          blockedMarkers: blocked,
          usableMarkers: usable,
        ),
        MediaUnlockStatus.blocked,
      );
    });

    test('home payload is usable', () {
      const body = '{"responseContext":{"visitorData":"CgJVUw"},'
          '"contents":{"singleColumnBrowseResultsRenderer":{"tabs":[]}}}';
      expect(
        innerTubeStatusFromBody(
          body,
          blockedMarkers: blocked,
          usableMarkers: usable,
        ),
        MediaUnlockStatus.unlocked,
      );
    });

    test('unknown payload stays undecidable so the caller can fall back', () {
      expect(
        innerTubeStatusFromBody(
          '{"error":{"code":404,"message":"Requested entity was not found."}}',
          blockedMarkers: blocked,
          usableMarkers: usable,
        ),
        isNull,
      );
      expect(
        innerTubeStatusFromBody(
          '',
          blockedMarkers: blocked,
          usableMarkers: usable,
        ),
        isNull,
      );
    });
  });

  group('decodeVisitorCountry', () {
    test('reads the country out of the nested visitor message', () {
      expect(
        decodeVisitorCountry(
          'CgtZMHF1a3FYNGVXMCjW9d_YBjIKCgJDThIEGgAgHQ%3D%3D',
        ),
        'CN',
      );
      expect(
        decodeVisitorCountry('CgtGTllrNDJmMjBqayj59d_YBjIKCgJKUBIEGgAgE0gB'),
        'JP',
      );
    });

    test('rejects junk instead of guessing', () {
      expect(decodeVisitorCountry(null), isNull);
      expect(decodeVisitorCountry(''), isNull);
      expect(decodeVisitorCountry('not-base64'), isNull);
      expect(decodeVisitorCountry('CgJVUw'), isNull);
    });
  });
}
