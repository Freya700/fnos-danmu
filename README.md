# fnos-danmu · 飞牛影视弹幕下载器

给飞牛影视（fnOS）媒体库自动下载弹幕的独立 Docker 服务。扫描媒体目录 → 解析片名与季集 → 从腾讯视频 / 爱奇艺 / 优酷 / 芒果TV / B站 / 弹弹play(可选) 匹配弹幕 → 生成与视频同名的 ASS 滚动弹幕字幕（`影片名_danmu].ass`），供飞牛影视、Emby、PotPlayer 等播放器直接加载，并提供一个中文 Web 管理界面。

- **5 个平台直连源全部免费、无需任何开发者凭证**：腾讯视频、爱奇艺、优酷、芒果TV、B站（直接抓取各平台播放器使用的弹幕接口）；弹弹play 聚合接口仅作可选兜底
- 零第三方 Python 依赖（仅用容器内 `curl` 发请求），镜像小、启动快
- 自动解析片名、季集与电影，按标题相似度 + 年份匹配剧集，支持手动别名映射
- Web 管理：连接飞牛影视、按影视库勾选下载、并发下载数（1–10 可调）、弹幕样式（显示区域全屏/半屏/三分之一屏、速度、字号、透明度）、任务队列与按剧集分组可展开的已完成列表
- 支持增量（最近 N 天）与全量扫描、强制重新下载、服务暂停/恢复开关
- 自动复用已有弹幕文件，不覆盖外挂字幕；已有 `*_danmu].ass` 可不重新下载、原地按新样式重排
- **新增入库检测**：配置并登录飞牛影视后，每轮扫描会调用飞牛 API（`/v/api/v1/item/list` + `/v/api/v1/media/itemfile/{guid}`）按入库时间 `create_time` 发现新增剧集/电影文件，并与本地目录扫描结果合并去重；未配置或接口不可用时自动回退为纯本地目录扫描
- **弹幕不重叠**：按真实文字宽度估宽排轨、同一轨道前一条完全进入画面后再排下一条；顶部/底部固定弹幕使用独立行（小区域优先分配给滚动弹幕），轨道已满的弹幕自动跳过，保证画面不重叠

## 快速部署

### 方式一：docker compose（推荐）

```bash
git clone https://github.com/Freya700/fnos-danmu.git
cd fnos-danmu

# 首次准备配置（配置文件会保存飞牛/弹弹play 凭证，不要提交到 git）
mkdir -p config && cp config.json config/config.json

# 按实际路径修改 docker-compose.yml 里的媒体目录挂载，然后启动
docker compose up -d --build
```

### 方式二：docker run

```bash
docker build -t fnos-danmu:latest .
mkdir -p ./config && cp config.json ./config/config.json

docker run -d --name fnos-danmu --restart unless-stopped \
  -p 8099:8099 \
  -v "$(pwd)/config:/config" \
  -v /vol2/1000/media:/vol2/1000/media \
  -e TZ=Asia/Shanghai \
  fnos-danmu:latest
```

启动后打开 `http://<NAS_IP>:8099`。

## 使用说明（Web 界面）

1. **① 连接飞牛影视**：填入飞牛后台地址（如 `http://192.168.1.100:5666`）、账号、密码，点「登录并读取媒体库」。成功后自动把该账号下的影视库名称和目录同步到下方列表。凭证只保存在本机 `config/config.json`（权限 600）。旁边的「获取并检测 API」会实际调用飞牛接口（条目列表 + 本地文件列表 + 最近 N 天入库统计）并反馈结果。
2. **② 选择影视库并下载**：勾选要下载弹幕的影视库（未勾选的库不会扫描），可点「保存设置」仅保存；或点「下载所选库（增量·近7天）」「下载所选库（全量）」立即运行。勾选「强制重新下载」会忽略缓存重新抓取。
   - **并发下载数**：可选 1–10 或直接输入，表示同时下载几个弹幕；点「保存并发数」后对正在进行的下载也立即生效。
3. **③ 弹幕样式设置**：**显示区域**可选「全屏 / 半屏（上半屏）/ 三分之一屏」，行数与轨道会按区域高度和字号自动适配（顶部对齐，不会裁掉最上一行；顶部/底部固定弹幕也会收拢到该区域内），并自动跳过会重叠的弹幕，保证画面不重叠；还可调速度（40–800 px/s）、字号、不透明度、固定弹幕时长。「保存设置」只影响之后新下载的弹幕；「保存并应用到已有弹幕」会把所选库里已有 `*_danmu].ass` 原地重排（保留文字、颜色与顶/底部弹幕），**服务暂停时也可使用**（只改写本地 ASS，不抓取弹幕）。
4. **④ 手动下载单个片名**：输入片名与集数（电影留空），直接生成 ASS 到配置目录。
5. **⑤ 弹弹play 凭证（可选）**：提高冷门/老剧匹配率，见下文。
6. **任务队列与已完成**：独立的大尺寸双栏窗口；左侧显示排队中/正在处理的视频，右侧「已完成」按剧集分组，点击剧集可展开查看具体集数、状态与弹幕条数（重启容器后会从缓存恢复历史完成记录）。

顶部的**服务开关**可随时暂停/开启：暂停会中止当前扫描并禁用所有下载与重排，但 Web 页面仍可访问，方便恢复。

## 命令行用法

```bash
# 扫描批量下载（增量 / 全量）
python danmu_service.py --scan
python danmu_service.py --scan --force

# 只处理指定影视库（可重复；all 表示全部）
python danmu_service.py --scan --lib 电影 --lib 动漫

# 处理单个视频 / 手动下载片名
python danmu_service.py --file "/vol2/1000/media/movie/xxx.mkv"
python danmu_service.py --title 武林外传 --ep 1 --out ./test.ass

# 生成后按新样式重排已有弹幕
python danmu_service.py --restyle --lib 电视剧

# 常驻：每 6 小时增量扫描 + Web 管理（容器默认启动方式）
python danmu_service.py --daemon --interval 21600 --web 0.0.0.0:8099
```

## 配置文件说明（`config.json`）

| 字段 | 说明 |
| --- | --- |
| `media_dirs` | 媒体根目录（容器内路径，需通过 `-v` 挂载） |
| `libraries` | 影视库名称 → 目录映射；连接飞牛成功后可自动生成 |
| `selected_libs` | Web 界面勾选的影视库 |
| `sources` | 弹幕源顺序，默认 `iqiyi`、`tencent`、`youku`、`mgtv`、`bilibili`、`dandanplay`：前一个源未命中（弹幕数不足 `min_comments`）才尝试下一个 |
| `min_comments` | 某源命中弹幕数达到该值才采用，否则尝试下一个源 |
| `workers` | 并发下载线程数（1–10，Web 界面可随时修改并立即生效） |
| `recent_days` | 增量扫描的天数 |
| `service_enabled` | 服务总开关 |
| `ass` | ASS 样式：`area`（显示区域 `full` 全屏 / `half` 半屏 / `third` 三分之一屏）、`font`、`font_size`、`opacity`、`speed`、`duration` 等 |
| `aliases` | 文件名 → 片名 的手动别名映射 |
| `dandanplay` | `enabled`、`app_id`、`app_secret`（可在 Web 界面验证并保存） |
| `fnos` | 飞牛地址/账号/密码/登录 token（由 Web 界面写入；token 失效时自动用账号密码重新登录） |

## 支持的数据源

| 源 | 标识 | 是否需要凭证 | 说明 |
| --- | --- | --- | --- |
| 爱奇艺 | `iqiyi` | 否 | 官方搜索 + 剧集列表 + `cmts.iqiyi.com` 弹幕分段 |
| 腾讯视频 | `tencent` | 否 | 搜索/剧集列表 + `dm.video.qq.com` 弹幕分段（含顶/底部弹幕） |
| 优酷 | `youku` | 否 | 搜索 + 开放平台剧集列表 + `acs.youku.com` 签名弹幕接口（每分钟一段） |
| 芒果TV | `mgtv` | 否 | 签名搜索 + 分月剧集列表 + `galaxy.bz.mgtv.com` 弹幕 CDN 分段 |
| B站 | `bilibili` | 否 | 搜索 + `api.bilibili.com` 弹幕 XML |
| 弹弹play | `dandanplay` | 是 | 聚合接口，需开发者 AppId / AppSecret；作为冷门/老剧兜底 |

> 说明：前 5 个直连源不需要任何账号或密钥，默认按「爱奇艺 → 腾讯视频 → 优酷 → 芒果TV → B站 → 弹弹play」顺序尝试，命中即停。弹弹play 凭证只影响最后这一路聚合源，不影响前面 5 个平台。

## 关于弹弹play 凭证（可选）

不填也能用上面 5 个平台直连源。弹弹play 能进一步提升老剧、冷门番剧的匹配率，它要求开发者应用凭证：

1. 打开 <https://dev.dandanplay.com> 注册开发者账号并登录；
2. 完善开发者资料、通过邮箱验证；
3. 「应用管理」→ 创建应用（用途写"个人 NAS 弹幕下载"），项目地址/联系方式需真实可验证；
4. 审核通过后复制 **AppId（纯数字）** 与 **AppSecret（长字符串）**，填到 Web ⑤ 卡片点「验证并保存」。

> 注意：AppId / AppSecret **不是**弹弹play 网站的账号密码。

## 弹幕文件命名与兼容性

- 生成的弹幕为 `<视频文件名>_danmu].ass`，与视频同目录同名，播放器（飞牛影视 / Emby / Jellyfin / PotPlayer）可直接加载为外挂字幕。
- 已存在的同名字幕文件不会被覆盖；如果某个视频已有 `*_danmu].ass`（包括 Emby 弹幕插件生成的文件），默认直接复用。
- 播放器需开启外挂字幕 / ASS 渲染才能看到滚动弹幕效果；若只显示静态字幕，可在播放器设置中调整 ASS 支持。

## 安全提示

- Web 管理界面没有登录鉴权，**请仅在可信局域网内使用**，不要把 8099 端口暴露到公网；如需外网访问请置于反向代理 + 认证之后。
- `config/config.json` 会保存飞牛账号密码和弹弹play 密钥，请勿上传或分享该文件（已加入 `.gitignore`）。
- 本项目仅用于个人自用媒体库的弹幕获取，请遵守相关网站服务条款及当地法律法规。

## License

[MIT](./LICENSE)
