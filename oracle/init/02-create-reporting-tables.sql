WHENEVER SQLERROR EXIT SQL.SQLCODE

ALTER SESSION SET CONTAINER = FREEPDB1;
ALTER SESSION SET CURRENT_SCHEMA = reporting;

CREATE TABLE rpt_category (
    id CLOB,
    name CLOB,
    status CLOB,
    summary CLOB,
    load_date DATE,
    load_id CLOB,
    relationships CLOB CHECK (relationships IS JSON),
    mapping_notes CLOB CHECK (mapping_notes IS JSON),
    content_history CLOB CHECK (content_history IS JSON),
    references CLOB CHECK (references IS JSON),
    notes CLOB CHECK (notes IS JSON),
    taxonomy_mappings CLOB CHECK (taxonomy_mappings IS JSON),
    category_pk VARCHAR2(32 CHAR)
);

CREATE TABLE rpt_classification_view (
    id CLOB,
    name CLOB,
    type CLOB,
    status CLOB,
    objective CLOB,
    audience CLOB CHECK (audience IS JSON),
    members CLOB CHECK (members IS JSON),
    mapping_notes CLOB CHECK (mapping_notes IS JSON),
    notes CLOB CHECK (notes IS JSON),
    content_history CLOB CHECK (content_history IS JSON),
    references CLOB CHECK (references IS JSON),
    view_pk VARCHAR2(32 CHAR)
);

CREATE TABLE rpt_version_summary (
    content_version CLOB,
    content_date DATE,
    total_weaknesses NUMBER(38),
    total_categories NUMBER(38),
    total_views NUMBER(38),
    version_pk VARCHAR2(32 CHAR)
);

CREATE TABLE rpt_weakness (
    id CLOB,
    name CLOB,
    abstraction CLOB,
    structure CLOB,
    status CLOB,
    description CLOB,
    likelihood_of_exploit CLOB,
    diagram CLOB,
    extended_description CLOB,
    related_weaknesses CLOB CHECK (related_weaknesses IS JSON),
    weakness_ordinalities CLOB CHECK (weakness_ordinalities IS JSON),
    applicable_platforms CLOB CHECK (applicable_platforms IS JSON),
    background_details CLOB CHECK (background_details IS JSON),
    modes_of_introduction CLOB CHECK (modes_of_introduction IS JSON),
    common_consequences CLOB CHECK (common_consequences IS JSON),
    detection_methods CLOB CHECK (detection_methods IS JSON),
    potential_mitigations CLOB CHECK (potential_mitigations IS JSON),
    demonstrative_examples CLOB CHECK (demonstrative_examples IS JSON),
    observed_examples CLOB CHECK (observed_examples IS JSON),
    references CLOB CHECK (references IS JSON),
    mapping_notes CLOB CHECK (mapping_notes IS JSON),
    content_history CLOB CHECK (content_history IS JSON),
    alternate_terms CLOB CHECK (alternate_terms IS JSON),
    related_attack_patterns CLOB CHECK (related_attack_patterns IS JSON),
    notes CLOB CHECK (notes IS JSON),
    taxonomy_mappings CLOB CHECK (taxonomy_mappings IS JSON),
    functional_areas CLOB CHECK (functional_areas IS JSON),
    affected_resources CLOB CHECK (affected_resources IS JSON),
    weakness_pk VARCHAR2(32 CHAR)
);

CREATE TABLE rpt_weakness_by_abstraction (
    abstraction CLOB,
    weakness_count NUMBER(38),
    abstraction_pk VARCHAR2(32 CHAR)
);

CREATE TABLE rpt_inventory_current_stock (
    stock_pk VARCHAR2(32 CHAR),
    warehouse_id CLOB,
    sku CLOB,
    quantity_on_hand NUMBER(38),
    occurred_at TIMESTAMP WITH TIME ZONE,
    last_event_id CLOB,
    PRIMARY KEY (stock_pk)
);

CREATE TABLE publication_watermarks (
    target_name VARCHAR2(128 CHAR) PRIMARY KEY,
    published_through TIMESTAMP(6)
);

CREATE TABLE rpt_activities (
    activity_pk VARCHAR2(36 CHAR) PRIMARY KEY,
    activity_id VARCHAR2(36 CHAR),
    zone NUMBER(38),
    activity_type VARCHAR2(8 CHAR),
    activity_subtype VARCHAR2(1 CHAR),
    testing_window VARCHAR2(6 CHAR),
    score BINARY_DOUBLE,
    activity_date DATE,
    completed_at TIMESTAMP WITH TIME ZONE,
    loaded_at TIMESTAMP WITH TIME ZONE,
    updated_at TIMESTAMP WITH TIME ZONE
);

CREATE TABLE publication_append_receipts (
    target_name VARCHAR2(128 CHAR) NOT NULL,
    batch_id VARCHAR2(256 CHAR) NOT NULL,
    PRIMARY KEY (target_name, batch_id)
);

CREATE TABLE rpt_activities_by_zone (
    activity_pk VARCHAR2(32 CHAR) PRIMARY KEY,
    activity_id VARCHAR2(36 CHAR),
    zone NUMBER(38),
    activity_type VARCHAR2(8 CHAR),
    activity_subtype VARCHAR2(1 CHAR),
    testing_window VARCHAR2(6 CHAR),
    score BINARY_DOUBLE,
    activity_date DATE,
    completed_at TIMESTAMP WITH TIME ZONE,
    loaded_at TIMESTAMP WITH TIME ZONE,
    updated_at TIMESTAMP WITH TIME ZONE
);

CREATE TABLE rpt_activity_score_summary (
    activity_score_summary_pk VARCHAR2(32 CHAR) PRIMARY KEY,
    activity_date DATE,
    zone NUMBER(38),
    testing_window VARCHAR2(6 CHAR),
    activity_count NUMBER(38),
    average_score BINARY_DOUBLE
);

CREATE TABLE rpt_activities_anomaly AS
    SELECT * FROM rpt_activities_by_zone WHERE 1 = 0;
ALTER TABLE rpt_activities_anomaly ADD PRIMARY KEY (activity_pk);

CREATE TABLE rpt_activity_score_anomaly AS
    SELECT * FROM rpt_activity_score_summary WHERE 1 = 0;
ALTER TABLE rpt_activity_score_anomaly ADD PRIMARY KEY (activity_score_summary_pk);

EXIT
