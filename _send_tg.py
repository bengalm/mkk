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
    f"🕐 {now}",
    "💰 现价: $80.46 (24h -2.24%, 区间80.21-83.98)",
    "",
    "📊 技术面",
    f"• 方向判定: {arrow} (信心 {c}) ⚠️ 较上次0.70偏多下调",
    "• EMA(4H): 价80.46 ≈ EMA20(80.47) > EMA50(77.35) > EMA200(74.20) → 多头排列在但价贴EMA20抉择点",
    "• RSI(14): 4H=54.34(由63降温,中性未超买卖) → 动能转弱",
    "• 资金费率: +0.01%/8h 极温和，多空不拥挤",
    "• OI: 338万SOL(~$2.72亿)，无极端",
    "",
    "📈 结构 & 动能",
    "• 日线: 6/25(66.27)→7/2(83.98)反弹+27%，已连2日回调至EMA20",
    "• 近2日81-83缩量震荡，84阻力未破，属反弹后方向待定非趋势反转",
    "• 阻力 83.95-84.0(前高) / 86.8 / 92.8(EMA200长压)",
    "• 支撑 80.21(24h低) / 79.5 / 77.9(7/2结构低)",
    "",
    "🧱 网格状态",
    "• 9笔买单78.22→80.12 + 1笔卖单80.6(各2.8张)，现价80.46贴卖单",
    "• 区间78-81震荡，网格中性运作接货中，与中性判定匹配",
    "",
    "🌐 消息面",
    "• SOL 6月连跌9月后自$66-70反弹至$80-85，链上稳定币份额35.5%+ETF 5月净流入$1.15亿",
    "• 分析师关注$77关键位，翻支撑上看$125-130；短期预测偏中性震荡",
    "",
    f"🎯 目标 ${sig['price_target']} · 🛑 止损 ${sig['stop_hint']}",
    "",
    "💡 结论: 中期趋势仍向上但短期动能降温。价回踩EMA20(80.47)为方向抉择点，RSI由63→54、连2日回调。当前中性，网格78-81区间正是其设计运作环境。破84(前高)确认多头延续/破77.5(结构低)转空方谨慎。",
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
