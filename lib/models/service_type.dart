import 'package:bett_box/enum/enum.dart';
import 'package:bett_box/models/media_unlock.dart';

/// 探测方式决定 `MediaUnlockChecker` 走哪套解析逻辑；新增一种就在这里加子类，
/// 并在 `MediaUnlockChecker._checkServiceType` 补一条分支。
sealed class ServiceProbe {
  const ServiceProbe();
}

/// Cloudflare `/cdn-cgi/trace` 文本探测：解出 ip/loc/colo/warp，拿不到 ip 视为被挡。
final class TraceProbe extends ServiceProbe {
  const TraceProbe({
    required this.hosts,
    this.blockedRegions = const {},
    this.fallbackUrl,
  });

  /// 依次尝试，拿到 ip 就停。
  final List<String> hosts;

  /// 出口地区命中即判不可用；留空表示只看边缘能否应答。
  final Set<String> blockedRegions;

  /// trace 拿不到结果时的页面兜底，只能判断通不通，没有地区。
  final String? fallbackUrl;
}

/// 服务页面 HTML 里用正则抽地区，给不暴露 trace 的服务用。
final class HtmlRegionProbe extends ServiceProbe {
  const HtmlRegionProbe({
    required this.url,
    required this.regionPatterns,
    this.blockedRegions = const {},
    this.blockedPaths = const [],
    this.unavailablePhrases = const [],
    this.usablePhrases = const [],
    this.limitedPhrases = const [],
    this.maxBody = 256 * 1024,
  });

  final String url;

  /// 按顺序尝试，第一处命中即为地区；写成字符串以保持注册表 const。
  final List<String> regionPatterns;

  /// 出口地区命中即判不可用。
  final Set<String> blockedRegions;

  /// 最终地址包含这些片段即判不可用，例如 sorry.google.com。
  final List<String> blockedPaths;

  /// 页面含这些短语（小写匹配）即判不可用。
  final List<String> unavailablePhrases;

  /// 页面必须包含其中之一才算可用；留空表示「没被上面几条判死就是可用」。
  /// 留空时，同意页/浏览器过旧页这类无关 200 页会被误判成可用。
  final List<String> usablePhrases;

  /// 页面含这些短语时只判受限，不影响视频播放，例如缺少 Premium。
  final List<String> limitedPhrases;

  /// 最多读取的响应体字节数；0 表示读到流结束。Gemini 的地区字段在页面后段。
  final int maxBody;
}

/// InnerTube JSON 探测：向服务的官方 web 客户端接口发一次 POST，按响应里的
/// 标记判定，不解析本地化文案。
final class InnerTubeProbe extends ServiceProbe {
  const InnerTubeProbe({
    required this.host,
    required this.path,
    required this.requestBody,
    required this.blockedMarkers,
    required this.usableMarkers,
    this.maxBody = 4096,
    this.fallback,
  });

  final String host;

  /// 含 key 与 `prettyPrint=false` 的完整路径。
  final String path;

  /// 常量 JSON 请求体（客户端名/版本/语言/browseId）。
  final String requestBody;

  /// 命任一即判不可用，例如 `MUSIC_UNAVAILABLE`（语言无关）。
  final List<String> blockedMarkers;

  /// 命任一即判可用，例如 `singleColumnBrowseResultsRenderer`。
  final List<String> usableMarkers;

  /// 最多读取的响应体字节数：两种结果都在 1 KB 内就能判定。
  final int maxBody;

  /// 接口改版（400/404）时的页面兜底。
  final HtmlRegionProbe? fallback;
}

/// 一个分流类型：同时描述分流规则集和该服务的连通性判定。
///
/// [platform] 复用媒体解锁的结果模型，所以类型既是分流项也是检测项；
/// [key] 与 `assets/scripts/routing.json` 的 rule-set tag 对齐。
class ServiceType {
  const ServiceType({
    required this.key,
    required this.name,
    required this.icon,
    required this.platform,
    required this.category,
    required this.sets,
    required this.probe,
  });

  final String key;
  final String name;
  final String icon;
  final MediaPlatform platform;
  final RouteCategory category;

  /// 分流页可选的规则集，`geosite:`/`geoip:` 前缀与 routing.json 的 set 一一对应。
  final List<String> sets;
  final ServiceProbe probe;
}

/// OpenAI 按账号条款不可用的地区；港澳节点即使网络通畅也判 blocked。
const openaiBlockedRegions = {
  'CN',
  'HK',
  'MO',
  'RU',
  'IR',
  'KP',
  'SY',
  'CU',
  'VE',
  'BY',
  'AF',
  'SS',
  'YE',
  'ZW',
  'MM',
  'SD',
  'SO',
  'CF',
};

const geminiBlockedRegions = {
  'CHN',
  'CN',
  'RUS',
  'RU',
  'BLR',
  'BY',
  'IRN',
  'IR',
  'PRK',
  'KP',
  'SYR',
  'SY',
  'CUB',
  'CU',
  'VEN',
  'VE',
  'MMR',
  'MM',
  'SDN',
  'SD',
  'AFG',
  'AF',
  'SSD',
  'SS',
  'YEM',
  'YE',
  'ZWE',
  'ZW',
};

/// YouTube 没有地区黑名单：不可用只由请求本身（跳转、状态码、页面文案）判定。
const youtubeBlockedRegions = <String>{};

const geminiRegionPatterns = [
  r',2,1,200,"([A-Z]{3})"',
  r'\[1,null,null,\d+,\d+,"([A-Z]{3})"',
];

const geminiUnavailablePhrases = [
  'not supported in your country',
  "isn't supported in your country",
  'not available in your country',
  'unavailable in your country',
  'not currently supported',
  "isn't currently supported",
  '不支持您所在的国家',
  '不支持你所在的国家',
  '无法在您所在的国家',
  '無法在您所在的國家',
  'ご利用いただけません',
];

/// YouTube 只按请求能否成功排序：服务端不按出口地区拒绝请求，所以没有地区黑名单。
/// Premium 不可用只影响面板标记，不影响视频播放，不能用来降级节点。
const youtubeRegionPatterns = [
  r'"INNERTUBE_CONTEXT_GL"\s*:\s*"([A-Z]{2})"',
  r'"countryCode"\s*:\s*"([A-Z]{2})"',
  r'"REQUEST_DOMAIN"\s*:\s*"([a-zA-Z]{2})"',
];

const youtubeUnavailablePhrases = [
  "youtube isn't available in your country",
  'youtube is not available in your country',
  'youtube is unavailable in your country',
  'www.google.cn',
];

/// 目前已收进注册表的分流类型。其他平台仍走 `MediaUnlockChecker` 里的老分支。
const serviceTypes = <ServiceType>[
  ServiceType(
    key: 'openai',
    name: 'ChatGPT',
    icon: 'ChatGPT.svg',
    platform: MediaPlatform.openai,
    category: RouteCategory.ai,
    sets: ['geosite:openai', 'geoip:openai'],
    probe: TraceProbe(
      hosts: ['chatgpt.com'],
      blockedRegions: openaiBlockedRegions,
    ),
  ),
  ServiceType(
    key: 'google-gemini',
    name: 'Gemini',
    icon: 'Gemini.svg',
    platform: MediaPlatform.gemini,
    category: RouteCategory.ai,
    sets: ['geosite:google-gemini'],
    probe: HtmlRegionProbe(
      url: 'https://gemini.google.com/',
      regionPatterns: geminiRegionPatterns,
      blockedRegions: geminiBlockedRegions,
      blockedPaths: ['sorry.google.com', 'unavailable'],
      unavailablePhrases: geminiUnavailablePhrases,
      maxBody: 0,
    ),
  ),
  ServiceType(
    key: 'youtube',
    name: 'YouTube',
    icon: 'YouTube.svg',
    platform: MediaPlatform.youtube,
    category: RouteCategory.streaming,
    sets: ['geosite:youtube'],
    probe: HtmlRegionProbe(
      url: 'https://www.youtube.com/premium',
      regionPatterns: youtubeRegionPatterns,
      blockedRegions: youtubeBlockedRegions,
      blockedPaths: ['sorry.google.com', 'www.google.cn'],
      unavailablePhrases: youtubeUnavailablePhrases,
      limitedPhrases: [
        'premium is not available in your country',
        'unavailable in your country',
      ],
    ),
  ),
  // 与 YouTube 共用 geosite：音乐域名本来就落在 YouTube 分流组里，只是可用性
  // 判定不同（视频正常、音乐被拒），所以 YouTube 组里额外派生一个按音乐探测排序的
  // 智能子组，解锁面板也用这份探测单独显示一行。
  ServiceType(
    key: 'youtube-music',
    name: 'YouTube Music',
    icon: 'YouTubeMusic.svg',
    platform: MediaPlatform.youtubemusic,
    category: RouteCategory.streaming,
    sets: ['geosite:youtube'],
    probe: youTubeMusicProbe,
  ),
];

final Map<String, ServiceType> serviceTypeByKey = Map.unmodifiable({
  for (final type in serviceTypes) type.key: type,
});

final Map<MediaPlatform, ServiceType> serviceTypeByPlatform = Map.unmodifiable({
  for (final type in serviceTypes) type.platform: type,
});

/// YouTube Music 的判定只看 Google 自己的响应：实测同一出口
/// www.youtube.com 正常而 music 仍被拒，且地区报 US 也被拒，
/// 所以这里不设地区黑名单、也不由地区反推状态。
const youTubeMusicRegionPatterns = [
  r'"INNERTUBE_CONTEXT_GL"\s*:\s*"([A-Z]{2})"',
];

const youTubeMusicProbe = InnerTubeProbe(
  host: 'music.youtube.com',
  path:
      '/youtubei/v1/browse?key=AIzaSyAO_FJ2SlqU8Q4STEHLGCilw_Y9_11qcW8&prettyPrint=false',
  requestBody:
      '{"context":{"client":{"clientName":"WEB_REMIX",'
      '"clientVersion":"1.20241127.01.00","hl":"en"}},"browseId":"FEmusic_home"}',
  blockedMarkers: ['MUSIC_UNAVAILABLE'],
  usableMarkers: ['singleColumnBrowseResultsRenderer'],
  fallback: HtmlRegionProbe(
    url: 'https://music.youtube.com/',
    regionPatterns: youTubeMusicRegionPatterns,
    usablePhrases: ['ytcfg'],
    unavailablePhrases: ['youtube music is not available in your area'],
    maxBody: 40 * 1024,
  ),
);
