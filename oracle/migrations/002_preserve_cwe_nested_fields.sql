WHENEVER SQLERROR EXIT SQL.SQLCODE

-- Run once against an existing reporting schema; existing rows are preserved.
-- Rebuild dbt models and republish to populate the added columns.
ALTER SESSION SET CONTAINER = FREEPDB1;

ALTER TABLE reporting.category ADD (
    relationships CLOB CHECK (relationships IS JSON),
    mapping_notes CLOB CHECK (mapping_notes IS JSON),
    content_history CLOB CHECK (content_history IS JSON),
    references CLOB CHECK (references IS JSON),
    notes CLOB CHECK (notes IS JSON),
    taxonomy_mappings CLOB CHECK (taxonomy_mappings IS JSON)
);

ALTER TABLE reporting.classification_view ADD (
    audience CLOB CHECK (audience IS JSON),
    members CLOB CHECK (members IS JSON),
    mapping_notes CLOB CHECK (mapping_notes IS JSON),
    notes CLOB CHECK (notes IS JSON),
    content_history CLOB CHECK (content_history IS JSON),
    references CLOB CHECK (references IS JSON)
);

ALTER TABLE reporting.weakness ADD (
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
    affected_resources CLOB CHECK (affected_resources IS JSON)
);

EXIT
