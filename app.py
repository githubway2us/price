import asyncio
import pandas as pd
from binance import AsyncClient, BinanceSocketManager, Client
from colorama import Fore, Style, init

# ======================
# INIT
# ======================
init(autoreset=True)

NOON_HOUR = 12
LOOKBACK_NOON = 10

# ======================
# TIMEFRAME MAP
# ======================
TIMEFRAME_MAP = {
    "1m": Client.KLINE_INTERVAL_1MINUTE,
    "5m": Client.KLINE_INTERVAL_5MINUTE,
    "15m": Client.KLINE_INTERVAL_15MINUTE,
    "30m": Client.KLINE_INTERVAL_30MINUTE,
    "1h": Client.KLINE_INTERVAL_1HOUR,
    "4h": Client.KLINE_INTERVAL_4HOUR,
    "1d": Client.KLINE_INTERVAL_1DAY,
}

# ======================
# UTILS
# ======================
def percent_bar(value: float) -> str:
    value = max(0, min(100, value))
    filled = int(value // 5)
    bar = "█" * filled + "-" * (20 - filled)

    if value < 49:
        return Fore.RED + bar + f" {value:.6f}%" + Style.RESET_ALL
    else:
        return Fore.GREEN + bar + f" {value:.6f}%" + Style.RESET_ALL


# ======================
# USER INPUT
# ======================
def select_symbols():
    print("\n🪙 ใส่ชื่อเหรียญ (ไม่ต้องใส่ USDT) สูงสุด 5 เหรียญ")
    print("ตัวอย่าง: BTC ETH SOL BNB XRP\n")

    raw = input("เหรียญที่ต้องการ: ").upper().split()
    return [f"{s}USDT" for s in raw[:5]]


def select_timeframe():
    print("\n⏱ เลือก Timeframe")
    print(" | ".join(TIMEFRAME_MAP.keys()))

    tf = input("Timeframe: ").lower()
    if tf not in TIMEFRAME_MAP:
        raise ValueError("❌ Timeframe ไม่ถูกต้อง")

    return TIMEFRAME_MAP[tf]


# ======================
# LOAD HISTORICAL DATA
# ======================
async def load_noon_data(client: AsyncClient, symbol: str, timeframe):
    klines = await client.get_klines(
        symbol=symbol,
        interval=timeframe,
        limit=500
    )

    df = pd.DataFrame(klines, columns=[
        "open_time", "open", "high", "low", "close", "volume",
        "close_time", "qav", "trades",
        "tbb", "tbq", "ignore"
    ])

    df["open_time"] = pd.to_datetime(df["open_time"], unit="ms")
    df["close"] = df["close"].astype(float)

    noon_df = df[df["open_time"].dt.hour == NOON_HOUR]
    return noon_df.tail(LOOKBACK_NOON)


# ======================
# MAIN
# ======================
async def main():
    symbols = select_symbols()
    timeframe = select_timeframe()

    print(f"\n✅ เหรียญที่เลือก: {symbols}")
    print(f"✅ Timeframe: {timeframe}\n")

    client = await AsyncClient.create()
    bm = BinanceSocketManager(client)

    noon_price_map = {}
    avg_price_map = {}

    print("📊 โหลดข้อมูลแท่งเที่ยงย้อนหลัง...\n")

    for sym in symbols:
        noon_df = await load_noon_data(client, sym, timeframe)

        if noon_df.empty:
            print(f"⚠️ {sym} ไม่มีแท่งเที่ยงใน timeframe นี้")
            continue

        noon_price_map[sym] = noon_df.iloc[-1]["close"]
        avg_price_map[sym] = noon_df["close"].mean()

        print(
            f"{sym} | "
            f"เที่ยงล่าสุด: {noon_price_map[sym]:,.2f} | "
            f"เฉลี่ย: {avg_price_map[sym]:,.2f}"
        )

    print("\n🚀 เริ่มแสดงราคาปัจจุบันแบบ Real-time\n")

    streams = [f"{s.lower()}@ticker" for s in symbols]
    socket = bm.multiplex_socket(streams)

    async with socket as stream:
        while True:
            msg = await stream.recv()
            data = msg["data"]

            symbol = data["s"]
            price = float(data["c"])
            high_24h = float(data["h"])
            low_24h = float(data["l"])

            if symbol not in noon_price_map:
                continue

            noon_price = noon_price_map[symbol]
            avg_price = avg_price_map[symbol]

            direction = "▲ ขึ้น" if price > noon_price else "▼ ลง"
            percent = (price / avg_price) * 100

            print(
                f"{symbol:8} | "
                f"ราคา: {price:,.6f} | "
                f"H: {high_24h:,.6f} | "
                f"L: {low_24h:,.6f} | "
                f"{direction:6} | "
                f"{percent_bar(percent)}"
            )


# ======================
# RUN
# ======================
if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n👋 ปิดระบบเรียบร้อย")
