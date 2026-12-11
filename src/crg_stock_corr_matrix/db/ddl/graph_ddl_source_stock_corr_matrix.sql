-- =====================================================================
-- source.stock_corr_matrix DDL
-- 참고: graph_ddl_v2.3.sql 의 source 스텁 관례
-- PostgreSQL
--
-- 전종목 시세 관계 long 테이블.
-- metric_type 은 return_corr_matrix, standardized_beta_matrix 만 저장한다.
-- 같은 출발·도착·지표당 1행. 자기 자신 쌍은 넣지 않는다.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS source;

CREATE TABLE source.stock_corr_matrix (
    src_company_name   text           NOT NULL,
    dst_company_name   text           NOT NULL,
    src_company_id     text           NOT NULL,
    dst_company_id     text           NOT NULL,
    src_industry_name  text           NOT NULL DEFAULT '',
    dst_industry_name  text           NOT NULL DEFAULT '',
    src_industry_id    text           NOT NULL DEFAULT '',
    dst_industry_id    text           NOT NULL DEFAULT '',
    score              numeric        NOT NULL,
    metric_type        text           NOT NULL,
    collected_at       timestamp      NOT NULL,

    PRIMARY KEY (src_company_id, dst_company_id, metric_type),

    CONSTRAINT stock_corr_matrix_not_self
        CHECK (src_company_id <> dst_company_id),
    CONSTRAINT stock_corr_matrix_metric_type
        CHECK (metric_type IN ('return_corr_matrix', 'standardized_beta_matrix'))
);

COMMENT ON TABLE source.stock_corr_matrix IS
    '전종목 시세 관계. 일간 수익률 상관과 표준화 베타';

COMMENT ON COLUMN source.stock_corr_matrix.src_company_name IS
    '출발 회사명';
COMMENT ON COLUMN source.stock_corr_matrix.dst_company_name IS
    '도착 회사명';
COMMENT ON COLUMN source.stock_corr_matrix.src_company_id IS
    '출발 회사 식별자. node_company.stock_code';
COMMENT ON COLUMN source.stock_corr_matrix.dst_company_id IS
    '도착 회사 식별자. node_company.stock_code';
COMMENT ON COLUMN source.stock_corr_matrix.src_industry_name IS
    '출발 회사의 주력 산업명. node_industry.industry_name';
COMMENT ON COLUMN source.stock_corr_matrix.dst_industry_name IS
    '도착 회사의 주력 산업명. node_industry.industry_name';
COMMENT ON COLUMN source.stock_corr_matrix.src_industry_id IS
    '출발 회사의 주력 산업 식별자. node_industry.industry_code';
COMMENT ON COLUMN source.stock_corr_matrix.dst_industry_id IS
    '도착 회사의 주력 산업 식별자. node_industry.industry_code';
COMMENT ON COLUMN source.stock_corr_matrix.score IS
    '지표 값. return_corr_matrix 는 수익률 Pearson 상관, standardized_beta_matrix 는 표준화 베타';
COMMENT ON COLUMN source.stock_corr_matrix.metric_type IS
    '지표 종류. return_corr_matrix, standardized_beta_matrix';
COMMENT ON COLUMN source.stock_corr_matrix.collected_at IS
    '이 행이 수집된 시각';

CREATE INDEX stock_corr_matrix_metric
    ON source.stock_corr_matrix (metric_type);
CREATE INDEX stock_corr_matrix_dst
    ON source.stock_corr_matrix (dst_company_id, src_company_id, metric_type);
