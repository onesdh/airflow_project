# krx_to_postgresql.py
from pykrx import stock as pkstock
from pykrx import bond as pkbond
from datetime import datetime
import pandas as pd
from sqlalchemy.exc import IntegrityError
from dags.db import get_engine
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy import Table, MetaData
from dateutil.relativedelta import relativedelta

def run_ddl():
    """
    KRX 주식, 펀더멘털, 수급, 외국인 보유율 데이터를
    PostgreSQL에 자동으로 적재하는 함수
    """
    engine = get_engine()
    
    # =========================================
    # 1. DDL 실행 (테이블 생성)
    # =========================================
    DDL = """
    CREATE TABLE IF NOT EXISTS stock_meta (
        ticker       VARCHAR(10) NOT NULL,
        market       VARCHAR(20) NOT NULL,
        name         VARCHAR(100) NOT NULL,
        sector       VARCHAR(100),
        list_date    DATE,
        delist_date  DATE,
        PRIMARY KEY (ticker, market)
    );

    CREATE TABLE IF NOT EXISTS stock_price_daily (
        date         DATE NOT NULL,
        ticker       VARCHAR(10) NOT NULL,
        market       VARCHAR(20) NOT NULL,
        open_price   BIGINT,
        high_price   BIGINT,
        low_price    BIGINT,
        close_price  BIGINT,
        volume       BIGINT,
        traded_value BIGINT,
        PRIMARY KEY (date, ticker, market)
    );

    CREATE TABLE IF NOT EXISTS stock_fundamental (
        date         DATE NOT NULL,
        ticker       VARCHAR(10) NOT NULL,
        market       VARCHAR(20) NOT NULL,
        per          FLOAT,
        pbr          FLOAT,
        eps          BIGINT,
        bps          BIGINT,
        dps          BIGINT,
        div          FLOAT,
        PRIMARY KEY (date, ticker, market)
    );

    CREATE TABLE IF NOT EXISTS stock_investor_trading (
        date         DATE NOT NULL,
        ticker       VARCHAR(10) NOT NULL,
        market       VARCHAR(20) NOT NULL,
        individual   BIGINT,
        foreigner    BIGINT,
        institution  BIGINT,
        etc          BIGINT,
        total        BIGINT,
        PRIMARY KEY (date, ticker, market)
    );

    -- 테이블 COMMENT
    COMMENT ON TABLE stock_meta IS '종목 메타 데이터';
    COMMENT ON TABLE stock_price_daily IS '일별 시세 데이터';
    COMMENT ON TABLE stock_fundamental IS '일별 펀더멘털 데이터';
    COMMENT ON TABLE stock_investor_trading IS '투자자별 매매 동향 데이터';
    COMMENT ON TABLE stock_foreign_ownership IS '외국인 보유율 데이터';

    -- 컬럼 COMMENT
    COMMENT ON COLUMN stock_meta.ticker IS '종목 코드';
    COMMENT ON COLUMN stock_meta.market IS '거래 시장 (KOSPI/KOSDAQ)';
    COMMENT ON COLUMN stock_meta.name IS '종목 이름';
    COMMENT ON COLUMN stock_meta.sector IS '업종';
    COMMENT ON COLUMN stock_meta.list_date IS '상장일';
    COMMENT ON COLUMN stock_meta.delist_date IS '상장폐지일';

    COMMENT ON COLUMN stock_price_daily.date IS '날짜';
    COMMENT ON COLUMN stock_price_daily.open_price IS '시가';
    COMMENT ON COLUMN stock_price_daily.high_price IS '고가';
    COMMENT ON COLUMN stock_price_daily.low_price IS '저가';
    COMMENT ON COLUMN stock_price_daily.close_price IS '종가';
    COMMENT ON COLUMN stock_price_daily.volume IS '거래량';
    COMMENT ON COLUMN stock_price_daily.traded_value IS '거래대금';

    COMMENT ON COLUMN stock_fundamental.per IS 'PER';
    COMMENT ON COLUMN stock_fundamental.pbr IS 'PBR';
    COMMENT ON COLUMN stock_fundamental.eps IS 'EPS';
    COMMENT ON COLUMN stock_fundamental.bps IS 'BPS';
    COMMENT ON COLUMN stock_fundamental.dps IS 'DPS';
    COMMENT ON COLUMN stock_fundamental.div IS '배당수익률';

    COMMENT ON COLUMN stock_investor_trading.individual IS '개인 매매금액';
    COMMENT ON COLUMN stock_investor_trading.foreigner IS '외국인 매매금액';
    COMMENT ON COLUMN stock_investor_trading.institution IS '기관 매매금액';
    COMMENT ON COLUMN stock_investor_trading.etc IS '기타법인 매매금액';
    COMMENT ON COLUMN stock_investor_trading.total IS '전체 매매금액';

    """
    
    with engine.connect() as conn:
        conn.execute(DDL)
    print("DDL 완료: 테이블 생성 완료")

def save_meta():
    engine = get_engine()
    # =========================================
    # 2. 종목 메타 데이터 적재
    # =========================================

    markets = ["KOSPI", "KOSDAQ"]
    meta_list = []

    for market in markets:
        tickers = pkstock.get_market_ticker_list(market = market)
        
        # 상장일 정보 가져오기
        df_index_listing = pkstock.get_index_listing_date(market)
        print('dfdfdfdf')
        print(df_index_listing)
        for ticker in tickers:
            name = pkstock.get_market_ticker_name(ticker)
            # 상장일 추출
            try:
                # '기준시점' 컬럼에서 날짜 가져오기, 점(.) 제거 후 datetime 변환
                from_date_str = df_index_listing.loc[ticker].기준시점.replace('.', '')
                list_date = datetime.strptime(from_date_str, "%Y%m%d").date()
            except Exception:
                list_date = None
            
            meta_list.append({
                "ticker": ticker,
                "market": market,
                "name": name,
                "list_date": list_date,
            })

    df_meta = pd.DataFrame(meta_list)
    print('메타데이터')
    print(df_meta.head())
    # -----------------------------------------
    # PostgreSQL Upsert
    # -----------------------------------------
    metadata = MetaData()
    metadata.reflect(bind=engine)
    stock_meta_table = metadata.tables['stock_meta']

    with engine.connect() as conn:
        for _, row in df_meta.iterrows():
            stmt = insert(stock_meta_table).values(
                ticker=row['ticker'],
                market=row['market'],
                name=row['name'],
                list_date=row['list_date']
            )
            stmt = stmt.on_conflict_do_update(
                index_elements=['ticker', 'market'],  # PK 기준
                set_={
                    'name': stmt.excluded.name,
                    'list_date': stmt.excluded.list_date
                }
            )
            conn.execute(stmt)

    print("종목 메타 upsert 완료 ✅")

def save_daily(start_date):
    engine = get_engine()
    df_meta = pd.read_sql("SELECT ticker, market FROM stock_meta", engine)
    print("DB에서 불러온 종목 메타:", df_meta.head())
    df_meta = df_meta.head(1)

    # 문자열 날짜 → datetime 변환
    start_dt = datetime.strptime(start_date, "%Y%m%d")
    end_dt = datetime.today()

    # 월 단위로 구간 쪼개기
    date_ranges = []
    cur = start_dt
    while cur < end_dt:
        nxt = cur + relativedelta(months=1) - relativedelta(days=1)
        if nxt > end_dt:
            nxt = end_dt
        date_ranges.append((cur.strftime("%Y%m%d"), nxt.strftime("%Y%m%d")))
        cur = nxt + relativedelta(days=1)

    print("📅 수집 구간:", date_ranges)

    # =========================================
    # 3. 일별 시세 적재
    # =========================================
    for _, row in df_meta.iterrows():
        ticker = row["ticker"]
        market = row["market"]

        for from_date, to_date in date_ranges:
            try:
                df_price = pkstock.get_market_ohlcv_by_date(from_date, to_date, ticker)
                if df_price.empty:
                    continue
                print("df_price")
                print(df_price.head(2))
                df_price.reset_index(inplace=True)
                df_price["ticker"] = ticker
                df_price["market"] = market
                df_price.rename(columns={
                    "날짜": "date",
                    "시가": "open_price",
                    "고가": "high_price",
                    "저가": "low_price",
                    "종가": "close_price",
                    "거래량": "volume",
                    "등락률": "traded_value"
                }, inplace=True)
                df_price.to_sql("stock_price_daily", engine, if_exists="append", index=False)
                print(f"✅ {ticker} ({market}) 시세 {from_date}~{to_date} 적재 완료")

            except Exception as e:
                print(f"❌ {ticker} ({market}) {from_date}~{to_date} 시세 에러: {e}")

    # =========================================
    # 4. 펀더멘털 적재
    # =========================================
    for _, row in df_meta.iterrows():
        ticker = row["ticker"]
        market = row["market"]

        for from_date, to_date in date_ranges:
            try:
                df_fund = pkstock.get_market_fundamental_by_date(from_date, to_date, ticker)
                if df_fund.empty:
                    continue
                df_fund.reset_index(inplace=True)
                print("df_fund")
                print(df_fund.head(2))
                df_fund["ticker"] = ticker
                df_fund["market"] = market
                df_fund.rename(columns={
                    "날짜": "date",
                    "PER":"per",
                    "PBR":"pbr",
                    "EPS":"eps",
                    "BPS":"bps",
                    "DPS":"dps",
                    "DIV":"div"
                }, inplace=True)
                df_fund.to_sql("stock_fundamental", engine, if_exists="append", index=False)
                print(f"✅ {ticker} ({market}) 펀더멘털 {from_date}~{to_date} 적재 완료")
            except Exception as e:
                print(f"❌ {ticker} ({market}) {from_date}~{to_date} 펀더멘털 에러: {e}")

    # =========================================
    # 5. 투자자별 매매동향 + 외국인 보유율 적재
    # =========================================
    for _, row in df_meta.iterrows():
        ticker = row["ticker"]
        market = row["market"]

        for from_date, to_date in date_ranges:
            try:
                # 투자자별 매매
                df_trade = pkstock.get_market_trading_value_by_date(from_date, to_date, ticker)
                if not df_trade.empty:
                    df_trade.reset_index(inplace=True)
                    print("df_trade")
                    print(df_trade.head(2))
                    df_trade["ticker"] = ticker
                    df_trade["market"] = market
                    df_trade.rename(columns={
                        "날짜": "date",
                        "개인":"individual",
                        "외국인합계":"foreigner",
                        "기관합계":"institution",
                        "기타법인":"etc",
                        "전체":"total"
                    }, inplace=True)
                    df_trade.to_sql("stock_investor_trading", engine, if_exists="append", index=False)
                    print(f"✅ 투자자별 매매 {ticker} ({market}) {from_date}~{to_date}")

                print(f"❌ {ticker} ({market}) {from_date}~{to_date} 수급/보유율 에러: {e}")

    print("펀더멘털 + 수급/외국인 보유율 적재 완료 🎉")
    print("일별 시세 적재 완료 ✅")

    
def run_krx_to_postgresql():
    start_date = "20250828"
    run_ddl()
    save_meta()
    save_daily(start_date)