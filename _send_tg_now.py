import yaml, json, urllib.request, datetime

with open('/root/mkk/config.yaml') as f:
    cfg = yaml.safe_load(f)
tok = cfg['notifier']['bot_token']
chat = cfg['notifier']['chat_id']

with open('/root/mkk/ai_signal.json') as f:
    sig = json.load(f)

now = datetime.datetime.utcnow().strftime('%Y-%m-%d %H:%M UTC')

d = sig['direction'].upper()
c = sig['confidence']
arrow = {"LONG": "🟢 偏多", "SHORT": "🔴 偏空", "NEUTRAL": "⚪ 中性"}.get(d, d)

lines = [
    "🤖 MKK AI趋势分析 — SOL-USDT",
    "━━━━━━━━━━━━━━━━━━",
    f"🕐 {now}  (上次: 07-05 中性 0.50)",
    "💰 现价: $96.5 (24h +3.7%, 区间92.49-98.16)",
    "",
    "📊 技术面",
    f"• 方向判定: {arrow} (信心 {c}) 连续中性,区间抉择未变",
    "• EMA(4H): 价96.43 > EMA20(94.63) > EMA50(96.02≈持平) < EMA200(102.41) → 短线收复,中期仍受200EMA压制",
    "• EMA(1D): 价96.42 < EMA20(100.02) < EMA50(102.90),正贴日线EMA200(96.81)下沿抉择",
    "• RSI(14): 4H=56.6 / 1D=39.8 → 双周期中性,无超买卖",
    "• 资金费率: +0.0033%/8h 极温和,当前期溢价-0.05%,多空不拥挤",
    "",
    "📈 结构 & 动能",
    "• 日线: 9月末起连6周走低,11/2砸出89.78低点后连2日修复至96.5",
    "• 4H反弹缩量: 近5根均量115万 vs 前20根均值164万(-30%) → 反弹质量偏弱",
    "• 阻力 98.13(反弹高) / 100(整数+EMA20日) / 102.4(4H EMA200)",
    "• 支撑 93.1(近低) / 89.8(双底)",
    "",
    "🧱 网格状态",
    "• 当前SOL-USDT-SWAP无挂单(接口返回空),网格未激活或已撤",
    "",
    "🌐 消息面",
    "• 美国SOL现货ETF连续5日净流出$4,420万,机构需求哑火",
    "• CoinGlass多空比0.92近月低位(偏空);但1h taker买卖比0.89,短线主动卖压仍在",
    "• 利好: Akash Network投票通过迁移至Solana;Google MPC托管支持Solana资产",
    "",
    f"🎯 目标 ${sig['price_target']} · 🛑 止损 ${sig['stop_hint']}",
    "",
    "💡 结论: 日线趋势仍空头排列,价格贴日线EMA200(96.8)做方向抉择;4H修复但缩量+ETF流出,98-100不破按震荡处理,89.8-98箱体。破100趋势转多/破93回踩箱底。中性判定与网格区间策略匹配。",
]
msg = "\n".join(lines)

url = f"https://api.telegram.org/bot{tok}/sendMessage"
payload = json.dumps({
    "chat_id": chat,
    "text": msg,
    "disable_web_page_preview": True,
}).encode()
req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"})
try:
    with urllib.request.urlopen(req, timeout=15) as resp:
        body = json.loads(resp.read().decode())
    print("TELEGRAM_OK ok=" + str(body.get("ok")))
    if not body.get("ok"):
        print("DETAIL:", body)
except Exception as e:
    print("TELEGRAM_FAIL:", e)
