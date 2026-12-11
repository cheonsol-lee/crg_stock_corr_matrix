-- =====================================================================
-- graph.edge_relates_to DDL
-- 참고: graph_ddl_v2.3.sql 의 파생 엣지 관례
-- PostgreSQL
--
-- 기업 쌍의 시세 기반 관계. metric_type 별로 1행.
-- 무방향 지표(return_corr, partial_corr, price_corr)는 한 방향만 저장하고
-- source_company_id < target_company_id 를 강제한다.
-- 방향 지표(standardized_beta)는 양방향을 각각 저장한다.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS graph;

CREATE TABLE graph.edge_relates_to (
    source_company_id  bigint         NOT NULL REFERENCES graph.node_company,
    target_company_id  bigint         NOT NULL REFERENCES graph.node_company,
    score              numeric(12,6)  NOT NULL,
    metric_type        text           NOT NULL,
    "window"           integer        NOT NULL,
    is_directional     bool           NOT NULL,
    loaded_at          timestamptz    NOT NULL DEFAULT now(),

    PRIMARY KEY (source_company_id, target_company_id, metric_type),

    CONSTRAINT relates_to_not_self
        CHECK (source_company_id <> target_company_id),
    CONSTRAINT relates_to_undirected_order
        CHECK (is_directional OR source_company_id < target_company_id)
);

COMMENT ON TABLE graph.edge_relates_to IS '기업 쌍의 시세 기반 관계. 수익률 상관·편상관·가격 상관·표준화 베타';

COMMENT ON COLUMN graph.edge_relates_to.source_company_id IS '관계의 출발 기업. node_company.company_id';
COMMENT ON COLUMN graph.edge_relates_to.target_company_id IS '관계의 도착 기업. node_company.company_id';
COMMENT ON COLUMN graph.edge_relates_to.score IS '지표 값. return_corr·partial_corr·price_corr는 [-1,1], standardized_beta는 범위를 넘을 수 있다';
COMMENT ON COLUMN graph.edge_relates_to.metric_type IS '지표 종류. return_corr, partial_corr, price_corr, standardized_beta';
COMMENT ON COLUMN graph.edge_relates_to."window" IS '유효 거래일 크기';
COMMENT ON COLUMN graph.edge_relates_to.is_directional IS '방향 여부. FALSE면 무방향(한 행), TRUE면 방향(양방향 각각 1행)';
COMMENT ON COLUMN graph.edge_relates_to.loaded_at IS '이 행이 마지막으로 적재된 시각';

CREATE INDEX relates_to_target
    ON graph.edge_relates_to (target_company_id, source_company_id, metric_type);
CREATE INDEX relates_to_metric
    ON graph.edge_relates_to (metric_type);
