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
    "💰 现价: $81.36 (24h -1.11%, 区间81.13-83.98)",
    "",
    "📊 技术面",
    f"• 方向判定: {arrow} (信心 {c})",
    "• EMA(4H): 价81.36 > EMA20(80.61) > EMA50(77.19)，多头排列维持",
    "• RSI(14) 4H=60.27 → 由63回落，仍处健康偏多区，未超买(<70)，上行空间充足",
    "• 资金费率: +0.0058%/8h 微正(~6.4% APR)，多空温和无极端，未拥挤",
    "• OI: 331.7万SOL(~$2.7亿)，仓位温和",
    "",
    "📈 结构 & 动能",
    "• 日线自6/25(66.27)连涨至7/3高83.95(+27%)，趋势明确向上",
    "• 近2日81-84缩量整理(4H量能由160-250万降至40-60万)，属突破后动能消化=多头flag非反转",
    "• 阻力 83.95-84.0(近期高) / 86.5(Mar前高)",
    "• 支撑 80.61(EMA20) / 80.0(整数关) / 79.48(网格底)",
    "",
    "🧱 网格状态",
    "• 10单: 7笔买单79.48-80.92 + 3笔卖单81.41-81.90(各3.6张)，现价81.36贴卖单沿",
    "• 累计+2.22U/16笔，ATR1.23，网格区间匹配当前整理，回踩即多头接货",
    "",
    "🌐 消息面",
    "• SOL RWA链上TVL创纪录$34亿(7/2) + Spiko代币化货币基金上线 → 机构采用加速(利好)",
    "• 恐贪指数23(极度恐惧) → 逆向偏多信号",
    "• 7月PUMP等生态代币大额解锁 → 链上情绪扰动(中性偏谨慎)",
    "",
    f"🎯 目标 ${sig['price_target']} · 🛑 止损 ${sig['stop_hint']}",
    "",
    "💡 结论: 中期多头结构未破，EMA/RSI/费率/消息面共振偏多，无超买无拥挤。短期81-84缩量整理为涨后消化，回踩80.6(EMA20)为多头加仓区；跌破79.5(网格底+结构位)方转谨慎。量能萎缩需放量确认上破84方加码。",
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
