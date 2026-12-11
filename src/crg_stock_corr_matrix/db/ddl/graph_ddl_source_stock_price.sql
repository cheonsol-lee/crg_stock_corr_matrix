-- =====================================================================
-- source.stock_price DDL
-- 참고: graph_ddl_v2.3.sql 의 source 스텁 관례
-- PostgreSQL
--
-- 일별 시세. 컬럼은 수집 원문을 그대로 담도록 모두 text 로 둔다.
-- 한 종목·한 기준일당 1행.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS source;

CREATE TABLE source.stock_price (
    base_dt           text        NOT NULL,
    stock_code        text        NOT NULL,
    stock_name        text,
    market_name       text,
    close_price       text,
    open_price        text,
    high_price        text,
    low_price         text,
    trade_volume      text,
    trade_value       text,
    change_rate       text,
    market_cap        text,
    listed_shares     text,
    collected_at      text        NOT NULL,
    PRIMARY KEY (stock_code, base_dt)
);

COMMENT ON TABLE source.stock_price IS '상장사 일별 시세';

COMMENT ON COLUMN source.stock_price.base_dt IS '기준일';
COMMENT ON COLUMN source.stock_price.stock_code IS '상장사의 종목코드';
COMMENT ON COLUMN source.stock_price.stock_name IS '종목명';
COMMENT ON COLUMN source.stock_price.market_name IS '시장구분. KOSPI, KOSDAQ 등';
COMMENT ON COLUMN source.stock_price.close_price IS '종가';
COMMENT ON COLUMN source.stock_price.open_price IS '시가';
COMMENT ON COLUMN source.stock_price.high_price IS '고가';
COMMENT ON COLUMN source.stock_price.low_price IS '저가';
COMMENT ON COLUMN source.stock_price.trade_volume IS '거래량';
COMMENT ON COLUMN source.stock_price.trade_value IS '거래대금';
COMMENT ON COLUMN source.stock_price.change_rate IS '등락률';
COMMENT ON COLUMN source.stock_price.market_cap IS '시가총액';
COMMENT ON COLUMN source.stock_price.listed_shares IS '상장주식수';
COMMENT ON COLUMN source.stock_price.collected_at IS '이 행이 수집된 시각';

CREATE INDEX stock_price_base_dt ON source.stock_price (base_dt);
CREATE INDEX stock_price_market ON source.stock_price (market_name);
