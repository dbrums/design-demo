WHENEVER SQLERROR EXIT SQL.SQLCODE

ALTER SESSION SET CONTAINER = FREEPDB1;

CREATE TABLE reporting.rpt_inventory_current_stock (
    stock_pk VARCHAR2(32 CHAR),
    warehouse_id CLOB,
    sku CLOB,
    quantity_on_hand NUMBER(38),
    occurred_at TIMESTAMP WITH TIME ZONE,
    last_event_id CLOB,
    PRIMARY KEY (stock_pk)
);

EXIT
