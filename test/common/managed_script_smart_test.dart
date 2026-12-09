import 'dart:convert';
import 'dart:io';

import 'package:bett_box/common/common.dart';
import 'package:code_forge/script.dart';
import 'package:flutter_test/flutter_test.dart';

import '../plugins/code_forge/support.dart';

void main() {
  TestWidgetsFlutterBinding.ensureInitialized();

  late Directory directory;
  setUpAll(() async {
    await initEditorNative();
    directory = await Directory.systemTemp.createTemp('managed_smart_test');
  });
  tearDownAll(() async {
    await directory.delete(recursive: true);
  });

  Future<Map<String, dynamic>> generate(
    Map<String, bool> options, {
    String prelude = '',
    List<Map<String, Object?>>? proxies,
  }) async {
    final input = File('${directory.path}/input.json');
    final output = File('${directory.path}/output.json');
    input.writeAsStringSync(
      json.encode({
        'proxies':
            proxies ??
            [
              {
                'name': 'HK 01',
                'type': 'ss',
                'server': 'hk.example.com',
                'port': 443,
                'cipher': 'aes-128-gcm',
                'password': 'pw',
              },
              {
                'name': 'HK 02',
                'type': 'ss',
                'server': 'hk2.example.com',
                'port': 443,
                'cipher': 'aes-128-gcm',
                'password': 'pw',
              },
            ],
        'proxy-groups': <Object>[],
        'rules': <Object>[],
      }),
    );
    await evaluateScriptFile(
      script: [
        if (prelude.isNotEmpty) prelude,
        await ManagedScript.readBundled(),
      ].join('\n'),
      inputPath: input.path,
      outputPath: output.path,
      customOptions: json.encode(options),
      token: 1,
    );
    return json.decode(output.readAsStringSync()) as Map<String, dynamic>;
  }

  List<Map<String, dynamic>> groups(Map<String, dynamic> config) =>
      (config['proxy-groups'] as List).cast<Map<String, dynamic>>();

  List<String> groupTypes(Map<String, dynamic> config) => [
    for (final group in groups(config)) '${group['name']}:${group['type']}',
  ];

  Map<String, dynamic> group(Map<String, dynamic> config, String name) =>
      groups(config).firstWhere((group) => group['name'] == name);

  test('smart select is off by default', () async {
    final config = await generate({'自动选择': true, '生成地区自动选择组': true});
    final types = groupTypes(config);
    expect(types, contains('自动选择:url-test'));
    expect(types, contains('香港-自动选择:url-test'));
    expect(types.where((type) => type.endsWith(':smart')), isEmpty);
  });

  test('smart select adds a smart group next to the auto groups', () async {
    final config = await generate({
      '自动选择': true,
      '生成地区自动选择组': true,
      '智能选择': true,
    });
    final types = groupTypes(config);
    expect(types, contains('自动选择:url-test'));
    expect(types, contains('智能选择:smart'));
    expect(types, contains('香港-自动选择:url-test'));
    expect(types.where((type) => type.endsWith(':url-test')).length, 2);

    final smart = group(config, '智能选择');
    expect(smart['proxies'], ['🇭🇰 HK 01', '🇭🇰 HK 02']);
    expect(smart['interval'], isNull);
    expect(smart['lazy'], isTrue);
    expect(smart['tolerance'], isNull);
    expect(smart['exclude-type'], 'DIRECT');
    expect(group(config, '默认代理')['proxies'], ['香港', '手动选择', '自动选择', '智能选择']);
    expect(group(config, 'AI')['proxies'], contains('智能选择'));
  });

  test('injected test url drives the generated group health checks', () async {
    const testUrl = 'https://cp.cloudflare.com/generate_204';
    final config = await generate(
      {'自动选择': true, '生成地区自动选择组': true, '智能选择': true},
      prelude:
          'const bettboxTestUrl = "$testUrl";\n'
          'const bettboxTestStatus = 204;',
    );
    final checked = groups(
      config,
    ).where((group) => group.containsKey('empty-fallback')).toList();
    expect(checked, isNotEmpty);
    // Only the direct group probes a domestic address of its own.
    expect(
      [
        for (final group in checked)
          if (group['url'] != testUrl) group['name'],
      ],
      ['直连'],
    );
    for (final group in checked.where((group) => group['url'] == testUrl)) {
      expect(group['expected-status'], 204, reason: '${group['name']}');
    }
  });

  test('generated groups fall back to the built-in test url', () async {
    final config = await generate({'自动选择': true, '智能选择': true});
    final checked = groups(
      config,
    ).where((group) => group.containsKey('empty-fallback')).toList();
    expect(checked, isNotEmpty);
    for (final group in checked.where((group) => group['name'] != '直连')) {
      expect(group['url'], 'http://www.google.com/blank.html');
      expect(group['expected-status'], isNull);
    }
  });

  test('region smart groups follow their own switch', () async {
    final autoOnly = await generate({'生成地区自动选择组': true});
    expect(groupTypes(autoOnly), contains('香港-自动选择:url-test'));
    expect(groupTypes(autoOnly), isNot(contains('香港-智能选择:smart')));

    final smartOnly = await generate({'生成地区智能选择组': true});
    expect(groupTypes(smartOnly), contains('香港-智能选择:smart'));
    expect(groupTypes(smartOnly), isNot(contains('香港-自动选择:url-test')));
    expect(group(smartOnly, '香港')['proxies'], [
      '香港-智能选择',
      '🇭🇰 HK 01',
      '🇭🇰 HK 02',
    ]);

    final both = await generate({'生成地区自动选择组': true, '生成地区智能选择组': true});
    final types = groupTypes(both);
    expect(types, contains('香港-自动选择:url-test'));
    expect(types, contains('香港-智能选择:smart'));
    expect(group(both, '香港')['proxies'], [
      '香港-自动选择',
      '香港-智能选择',
      '🇭🇰 HK 01',
      '🇭🇰 HK 02',
    ]);

    final globalOnly = await generate({'智能选择': true});
    expect(groupTypes(globalOnly), contains('智能选择:smart'));
    expect(groupTypes(globalOnly), isNot(contains('香港-智能选择:smart')));
  });

  test('region smart group follows the saved region order', () async {
    final config = await generate({
      '生成地区自动选择组': true,
      '生成地区智能选择组': true,
    }, prelude: "const bettboxOrder = ['香港'];");
    final types = groupTypes(config);
    expect(
      types.indexOf('香港-自动选择:url-test'),
      lessThan(types.indexOf('香港-智能选择:smart')),
    );
    expect(
      types.indexOf('香港-智能选择:smart'),
      lessThan(types.indexOf('香港:select')),
    );
  });

  final mysteryProxy = {
    'name': 'Mystery 01',
    'type': 'ss',
    'server': 'mystery.example.com',
    'port': 443,
    'cipher': 'aes-128-gcm',
    'password': 'pw',
  };

  test('unmatched nodes form the other-node group by default', () async {
    final config = await generate({}, proxies: [
      {
        'name': 'HK 01',
        'type': 'ss',
        'server': 'hk.example.com',
        'port': 443,
        'cipher': 'aes-128-gcm',
        'password': 'pw',
      },
      {
        'name': 'HK 02',
        'type': 'ss',
        'server': 'hk2.example.com',
        'port': 443,
        'cipher': 'aes-128-gcm',
        'password': 'pw',
      },
      mysteryProxy,
    ]);
    expect(groupTypes(config), contains('其他节点:select'));
    expect(group(config, '其他节点')['proxies'], ['Mystery 01']);
    expect(group(config, '默认代理')['proxies'], contains('其他节点'));
    expect(group(config, 'AI')['proxies'], contains('其他节点'));
  });

  test('the other-node group switch removes the group but keeps its nodes', () async {
    final config = await generate({'其他节点': false}, proxies: [
      {
        'name': 'HK 01',
        'type': 'ss',
        'server': 'hk.example.com',
        'port': 443,
        'cipher': 'aes-128-gcm',
        'password': 'pw',
      },
      {
        'name': 'HK 02',
        'type': 'ss',
        'server': 'hk2.example.com',
        'port': 443,
        'cipher': 'aes-128-gcm',
        'password': 'pw',
      },
      mysteryProxy,
    ]);
    final names = [for (final g in groups(config)) g['name'] as String];
    expect(names, isNot(contains('其他节点')));
    expect(group(config, '默认代理')['proxies'], isNot(contains('其他节点')));
    expect(group(config, 'AI')['proxies'], isNot(contains('其他节点')));
    expect(group(config, '手动选择')['proxies'], contains('Mystery 01'));
  });

  final netflixProxy = {
    'name': 'HK Netflix 解锁 01',
    'type': 'ss',
    'server': 'hk-nf.example.com',
    'port': 443,
    'cipher': 'aes-128-gcm',
    'password': 'pw',
  };

  final streamingProxy = {
    'name': 'Mystery Streaming 01',
    'type': 'ss',
    'server': 'mystery-stream.example.com',
    'port': 443,
    'cipher': 'aes-128-gcm',
    'password': 'pw',
  };

  test('streaming-tagged nodes form the streaming group by default', () async {
    final config = await generate({}, proxies: [
      {
        'name': 'HK 01',
        'type': 'ss',
        'server': 'hk.example.com',
        'port': 443,
        'cipher': 'aes-128-gcm',
        'password': 'pw',
      },
      netflixProxy,
      streamingProxy,
    ]);
    expect(groupTypes(config), contains('流媒体:select'));
    // 地区命中与流媒体命中不互斥：Netflix 节点同时进入香港组。
    expect(group(config, '流媒体')['proxies'], [
      '🇭🇰 HK Netflix 解锁 01',
      'Mystery Streaming 01',
    ]);
    expect(group(config, '香港')['proxies'], [
      '🇭🇰 HK 01',
      '🇭🇰 HK Netflix 解锁 01',
    ]);
    expect(
      group(config, '默认代理')['proxies'],
      containsAllInOrder(['香港', '流媒体', '其他节点']),
    );
    expect(group(config, 'AI')['proxies'], contains('流媒体'));
    // 纯流媒体节点未命中任何地区，仍归入其他节点，与倍率组行为一致。
    expect(group(config, '其他节点')['proxies'], ['Mystery Streaming 01']);
  });

  test('the streaming group switch removes the group but keeps its nodes', () async {
    final config = await generate({'生成流媒体组': false}, proxies: [
      netflixProxy,
      streamingProxy,
    ]);
    final names = [for (final g in groups(config)) g['name'] as String];
    expect(names, isNot(contains('流媒体')));
    expect(group(config, '默认代理')['proxies'], isNot(contains('流媒体')));
    expect(group(config, 'AI')['proxies'], isNot(contains('流媒体')));
    expect(group(config, '香港')['proxies'], ['🇭🇰 HK Netflix 解锁 01']);
    expect(
      group(config, '手动选择')['proxies'],
      containsAll(['🇭🇰 HK Netflix 解锁 01', 'Mystery Streaming 01']),
    );
  });

  test('streaming group follows the region auto/smart switches', () async {
    final config = await generate({
      '生成地区自动选择组': true,
      '生成地区智能选择组': true,
    }, proxies: [netflixProxy]);
    final types = groupTypes(config);
    expect(types, contains('流媒体-自动选择:url-test'));
    expect(types, contains('流媒体-智能选择:smart'));
    expect(group(config, '流媒体')['proxies'], [
      '流媒体-自动选择',
      '流媒体-智能选择',
      '🇭🇰 HK Netflix 解锁 01',
    ]);
  });

  test('a same-named custom region wins over the built-in streaming group', () async {
    final config = await generate(
      {},
      prelude:
          "const bettboxRegions = ['流媒体'];"
          "const bettboxCustomRegions = [{'name':'流媒体','regex':'自定义流媒体'}];",
      proxies: [
        {
          'name': '自定义流媒体 01',
          'type': 'ss',
          'server': 'custom.example.com',
          'port': 443,
          'cipher': 'aes-128-gcm',
          'password': 'pw',
        },
        netflixProxy,
      ],
    );
    final names = [for (final g in groups(config)) g['name'] as String];
    expect(
      names.toSet().length,
      names.length,
      reason: 'duplicate proxy group names: $names',
    );
    expect(names.where((name) => name == '流媒体').length, 1);
    // 自定义地区的正则胜出：Netflix 节点不再被拉进流媒体组。
    expect(group(config, '流媒体')['proxies'], ['自定义流媒体 01']);
  });

  test('minimal mode adds smart select too', () async {
    final config = await generate({
      '自动选择': true,
      '极简国内外分流模式': true,
      '智能选择': true,
    });
    expect(groupTypes(config), [
      '默认代理:select',
      '自动选择:url-test',
      '智能选择:smart',
      'AdBlock:select',
      '直连:select',
    ]);
    expect(group(config, '默认代理')['proxies'], [
      '🇭🇰 HK 01',
      '🇭🇰 HK 02',
      '自动选择',
      '智能选择',
    ]);
  });

  test('smart select works without the url-test auto group', () async {
    final config = await generate({'极简国内外分流模式': true, '智能选择': true});
    expect(groupTypes(config), [
      '默认代理:select',
      '智能选择:smart',
      'AdBlock:select',
      '直连:select',
    ]);
  });

  test('subscription groups are off by default', () async {
    final config = await generate({
      '自动选择': true,
      '智能选择': true,
    }, prelude: "const bettboxSubscriptionPrefix = 'A';");
    expect(groupTypes(config).where((type) => type.startsWith('订阅 ')), isEmpty);
  });

  test('subscription groups follow the prefix and switches', () async {
    final config = await generate({
      '每订阅一个分组': true,
      '自动选择': true,
      '智能选择': true,
    }, prelude: "const bettboxSubscriptionPrefix = 'A';");
    final types = groupTypes(config);
    expect(types, contains('订阅 A:select'));
    expect(types, contains('订阅 A-自动选择:url-test'));
    expect(types, contains('订阅 A-智能选择:smart'));
    expect(group(config, '订阅 A')['proxies'], [
      '订阅 A-自动选择',
      '订阅 A-智能选择',
      '🇭🇰 HK 01',
      '🇭🇰 HK 02',
    ]);
    expect(group(config, '默认代理')['proxies'], contains('订阅 A'));
    expect(group(config, 'AI')['proxies'], contains('订阅 A'));
  });

  test('subscription groups only add enabled sub groups', () async {
    final config = await generate({
      '每订阅一个分组': true,
      '智能选择': true,
    }, prelude: "const bettboxSubscriptionPrefix = 'B';");
    expect(groupTypes(config), contains('订阅 B:select'));
    expect(groupTypes(config), contains('订阅 B-智能选择:smart'));
    expect(groupTypes(config), isNot(contains('订阅 B-自动选择:url-test')));
    expect(group(config, '订阅 B')['proxies'], [
      '订阅 B-智能选择',
      '🇭🇰 HK 01',
      '🇭🇰 HK 02',
    ]);
  });

  test('subscription groups need a bundle prefix', () async {
    final config = await generate({'每订阅一个分组': true, '自动选择': true});
    expect(groupTypes(config).where((type) => type.startsWith('订阅 ')), isEmpty);
  });

  test('subscription groups work in minimal mode', () async {
    final config = await generate({
      '每订阅一个分组': true,
      '极简国内外分流模式': true,
      '智能选择': true,
    }, prelude: "const bettboxSubscriptionPrefix = 'C';");
    final types = groupTypes(config);
    expect(types, contains('订阅 C:select'));
    expect(types, contains('订阅 C-智能选择:smart'));
    expect(group(config, '默认代理')['proxies'], contains('订阅 C'));
  });

  test('built-in YouTube group gets a service smart subgroup', () async {
    final config = await generate({'智能选择': true});

    expect(groupTypes(config), contains('YouTube-智能选择:smart'));
    final types = groupTypes(config);
    expect(
      types.indexOf('YouTube-智能选择:smart'),
      lessThan(types.indexOf('YouTube:select')),
    );
    final smart = group(config, 'YouTube-智能选择');
    expect(smart['service'], 'youtube');
    expect(smart['proxies'], ['🇭🇰 HK 01', '🇭🇰 HK 02']);
    final youtube = group(config, 'YouTube');
    expect(youtube['proxies'], [
      'YouTube-智能选择',
      'YouTube Music-智能选择',
      '默认代理',
      '手动选择',
      '智能选择',
      '香港',
    ]);
    expect(youtube['default-selected'], 'YouTube-智能选择');
  });

  test('built-in YouTube group stays unchanged without smart select', () async {
    final config = await generate({'自动选择': true});

    expect(groupTypes(config), contains('YouTube:select'));
    expect(groupTypes(config), isNot(contains('YouTube-智能选择:smart')));
    expect(group(config, 'YouTube')['proxies'], [
      '默认代理',
      '手动选择',
      '自动选择',
      '香港',
    ]);
    expect(group(config, 'YouTube').containsKey('service'), false);
    expect(group(config, 'YouTube').containsKey('default-selected'), false);
  });

  test('built-in YouTube subgroup follows the YouTube switch', () async {
    final config = await generate({'智能选择': true, 'YouTube': false});

    expect(groupTypes(config), isNot(contains('YouTube:select')));
    expect(groupTypes(config), isNot(contains('YouTube-智能选择:smart')));
  });

  test('service smart groups follow the group pin switch', () async {
    final pinned = await generate({'智能选择': true});
    expect(group(pinned, 'YouTube-智能选择')['pin'], 'group');
    // 只有带 service 键的派生组带 pin；基础智能选择组保持轮换，不受影响。
    expect(group(pinned, '智能选择').containsKey('pin'), isFalse);

    final perSite = await generate({'智能选择': true, '智能选择整组固定': false});
    expect(group(perSite, 'YouTube-智能选择')['pin'], 'site');
  });

  test('YouTube Music is a member of the YouTube group, not a group', () async {
    final config = await generate({'智能选择': true});

    // 音乐没有自己的分流组：流量仍由 geosite:youtube 落到 YouTube 组。
    expect(groupTypes(config), isNot(contains('YouTube Music:select')));
    final rules = (config['rules'] as List).cast<String>();
    expect(rules.where((r) => r.contains('music.youtube.com')), isEmpty);

    // 音乐排序靠 YouTube 组内的一个独立 smart 子组，默认不选，留给用户在本组内切换。
    final music = group(config, 'YouTube Music-智能选择');
    expect(music['type'], 'smart');
    expect(music['service'], 'youtube-music');
    expect(music['pin'], 'group');
    expect(music['proxies'], ['🇭🇰 HK 01', '🇭🇰 HK 02']);
    expect(group(config, 'YouTube')['proxies'], contains('YouTube Music-智能选择'));

    final types = groupTypes(config);
    expect(
      types.indexOf('YouTube Music-智能选择:smart'),
      lessThan(types.indexOf('YouTube:select')),
      reason: 'proxy group order: $types',
    );
  });

  test('YouTube Music subgroup follows the smart and YouTube switches', () async {
    final noSmart = await generate({'智能选择': false});
    expect(groupTypes(noSmart), isNot(contains('YouTube Music-智能选择:smart')));
    expect(
      group(noSmart, 'YouTube')['proxies'],
      isNot(contains('YouTube Music-智能选择')),
    );

    final noYouTube = await generate({'智能选择': true, 'YouTube': false});
    expect(groupTypes(noYouTube), isNot(contains('YouTube Music-智能选择:smart')));
  });

  test('YouTube Music subgroup yields to a same-named route', () async {
    const clashRoute =
        "{'name':'YouTube Music-智能选择','sets':[{'type':'geosite','tag':'youtube'}],'target':'直连'}";
    final config = await generate(
      {'智能选择': true},
      prelude: 'const bettboxRoutes = [$clashRoute];',
    );

    expect(
      group(config, 'YouTube')['proxies'],
      isNot(contains('YouTube Music-智能选择')),
    );
    expect(groupTypes(config), contains('YouTube Music-智能选择:select'));
  });

  test('built-in YouTube subgroup sorts before its parent', () async {
    final config = await generate(
      {'智能选择': true},
      prelude: "const bettboxOrder = ['YouTube','YouTube-智能选择'];",
    );

    final types = groupTypes(config);
    expect(
      types.indexOf('YouTube-智能选择:smart'),
      lessThan(types.indexOf('YouTube:select')),
      reason: 'proxy group order: $types',
    );
  });

  test('built-in YouTube subgroup yields to a same-named route', () async {
    const clashRoute =
        "{'name':'YouTube-智能选择','sets':[{'type':'geosite','tag':'youtube'}],'target':'直连'}";
    final config = await generate(
      {'智能选择': true},
      prelude: 'const bettboxRoutes = [$clashRoute];',
    );

    final names = [for (final group in groups(config)) group['name'] as String];
    expect(
      names.toSet().length,
      names.length,
      reason: 'duplicate proxy group names: $names',
    );
    expect(
      group(config, 'YouTube')['proxies'],
      isNot(contains('YouTube-智能选择')),
    );
  });

  const chatGPTRoute =
      "{'name':'ChatGPT','sets':[{'type':'geosite','tag':'openai'}],'target':'直连'}";
  const chatGPTRoutePrelude = 'const bettboxRoutes = [$chatGPTRoute];';

  test('custom YouTube route gets a service smart subgroup', () async {
    const youtubeRoute =
        "{'name':'YouTube 自定义','sets':[{'type':'geosite','tag':'youtube'}],'target':'直连'}";
    final config = await generate(
      {'智能选择': true},
      prelude: 'const bettboxRoutes = [$youtubeRoute];',
    );

    expect(groupTypes(config), contains('YouTube 自定义-智能选择:smart'));
    expect(group(config, 'YouTube 自定义-智能选择')['service'], 'youtube');
  });

  test('custom service route gets a smart subgroup', () async {
    final config = await generate({'智能选择': true}, prelude: chatGPTRoutePrelude);

    expect(groupTypes(config), contains('ChatGPT-智能选择:smart'));
    final types = groupTypes(config);
    expect(
      types.indexOf('ChatGPT-智能选择:smart'),
      lessThan(types.indexOf('ChatGPT:select')),
    );
    final smart = group(config, 'ChatGPT-智能选择');
    expect(smart['service'], 'openai');
    expect(smart['proxies'], ['🇭🇰 HK 01', '🇭🇰 HK 02']);
    expect(group(config, 'ChatGPT')['proxies'], [
      'ChatGPT-智能选择',
      '默认代理',
      '手动选择',
      '智能选择',
      '香港',
      '直连',
    ]);
  });

  test('custom service route keeps its explicit default target', () async {
    final config = await generate({'智能选择': true}, prelude: chatGPTRoutePrelude);

    expect(group(config, 'ChatGPT')['default-selected'], '直连');
  });

  test('custom service route stays unchanged without smart select', () async {
    final config = await generate({'自动选择': true}, prelude: chatGPTRoutePrelude);

    expect(groupTypes(config), isNot(contains('ChatGPT-智能选择:smart')));
    expect(
      groups(config).where((group) => group['name'] == 'ChatGPT-智能选择'),
      isEmpty,
    );
    expect(
      groups(config).where(
        (group) => group['type'] == 'smart' && group['name'] == 'ChatGPT-智能选择',
      ),
      isEmpty,
    );
  });

  test('custom service route dedupes its derived smart name', () async {
    const clashRoute =
        "{'name':'ChatGPT-智能选择','sets':[{'type':'geosite','tag':'openai'}],'target':'直连'}";
    Future<Map<String, dynamic>> withRoutes(String routes) =>
        generate({'智能选择': true}, prelude: 'const bettboxRoutes = $routes;');

    Set<String> serviceSmartGroups(Map<String, dynamic> config) => {
      for (final group in groups(config))
        if (group['type'] == 'smart' && group['service'] == 'openai')
          group['name'] as String,
    };

    // The colliding route is declared first, so it owns `ChatGPT-智能选择` and the
    // guard drops ChatGPT's derived name: one smart group, from the colliding
    // route, and ChatGPT keeps its plain member list.
    const clashFirst = '[$clashRoute,$chatGPTRoute]';
    final clashFirstConfig = await withRoutes(clashFirst);
    final clashFirstNames = [
      for (final group in groups(clashFirstConfig)) group['name'] as String,
    ];
    expect(
      clashFirstNames.toSet().length,
      clashFirstNames.length,
      reason: 'duplicate proxy group names in $clashFirst: $clashFirstNames',
    );
    final clashFirstChatGPT = group(clashFirstConfig, 'ChatGPT');
    expect(clashFirstChatGPT['proxies'], isNot(contains('ChatGPT-智能选择')));
    expect(clashFirstChatGPT['default-selected'], '直连');
    // A removed guard would add a second smart group here.
    expect(serviceSmartGroups(clashFirstConfig), {'ChatGPT-智能选择-智能选择'});

    // ChatGPT comes first and claims the derived name, so the duplicate-named
    // route is dropped instead and ChatGPT keeps exactly that one subgroup.
    const chatGPTFirst = '[$chatGPTRoute,$clashRoute]';
    final chatGPTFirstConfig = await withRoutes(chatGPTFirst);
    final chatGPTFirstNames = [
      for (final group in groups(chatGPTFirstConfig)) group['name'] as String,
    ];
    expect(
      chatGPTFirstNames.toSet().length,
      chatGPTFirstNames.length,
      reason:
          'duplicate proxy group names in $chatGPTFirst: $chatGPTFirstNames',
    );
    final chatGPTFirstChatGPT = group(chatGPTFirstConfig, 'ChatGPT');
    expect((chatGPTFirstChatGPT['proxies'] as List).first, 'ChatGPT-智能选择');
    expect(chatGPTFirstChatGPT['default-selected'], '直连');
    expect(serviceSmartGroups(chatGPTFirstConfig), {'ChatGPT-智能选择'});
  });

  test('derived smart subgroup sorts before its parent', () async {
    const clashRoute =
        "{'name':'ChatGPT-智能选择','sets':[{'type':'geosite','tag':'openai'}],'target':'直连'}";
    // The saved order names the derived group after its parent; the core parses
    // groups in order, so a subgroup emitted later than its parent fails to load.
    final config = await generate(
      {'智能选择': true},
      prelude:
          'const bettboxRoutes = [$chatGPTRoute,$clashRoute];\n'
          "const bettboxOrder = ['ChatGPT','ChatGPT-智能选择'];",
    );

    final types = groupTypes(config);
    expect(
      types.indexOf('ChatGPT-智能选择:smart'),
      lessThan(types.indexOf('ChatGPT:select')),
      reason: 'proxy group order: $types',
    );
  });
}
