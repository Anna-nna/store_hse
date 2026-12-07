-- Витрины iceberg.marts. Скрипт идемпотентен: можно выполнять повторно.
-- Типы подобраны по iceberg.raw (в Trino integer, varchar, decimal(12, 2), timestamp(6))
-- и по выражениям из sql/facts.sql и sql/dimensions.sql.

create schema if not exists iceberg.marts;

-- Заказы без тестовых: одна строка на order_id. Партиции по дате заказа.
create table if not exists iceberg.marts.fct_orders (
    order_id integer,
    customer_id integer,
    order_date date,
    ordered_at timestamp(6),
    order_status varchar,
    order_amount decimal(12, 2),
    paid_amount decimal(12, 2),
    refunded_amount decimal(12, 2),
    net_paid_amount decimal(12, 2),
    successful_payments_count bigint,
    first_paid_at timestamp(6),
    is_confirmed boolean,
    items_count bigint
)
with (partitioning = array['order_date']);

-- Позиции заказов: одна строка на пару "заказ - товар", ключ '<order_id>-<product_id>'.
-- line_amount = quantity * unit_price - discount_amount. В Trino результат имеет расширенную
-- точность (integer приводится к decimal(10, 0), затем decimal(23, 2)), поэтому decimal(12, 2)
-- не подходит: MERGE упал бы на несовпадении типов. Берём decimal(38, 2) с запасом.
create table if not exists iceberg.marts.fct_order_items (
    order_item_id varchar,
    order_id integer,
    product_id integer,
    customer_id integer,
    order_date date,
    quantity integer,
    unit_price decimal(12, 2),
    discount_amount decimal(12, 2),
    line_amount decimal(38, 2),
    is_confirmed boolean
)
with (partitioning = array['order_date']);

-- Клиенты, включая тех, у кого нет покупок (first_confirmed_* тогда null).
-- confirmed_orders_count - результат count, поэтому bigint; confirmed_revenue приводится в запросе к decimal(18, 2).
create table if not exists iceberg.marts.dim_customers (
    customer_id integer,
    registered_at timestamp(6),
    city varchar,
    acquisition_channel varchar,
    first_confirmed_order_id integer,
    first_confirmed_at timestamp(6),
    confirmed_orders_count bigint,
    confirmed_revenue decimal(18, 2),
    is_buyer boolean
);

-- Товары с категорией и родительскими категориями.
create table if not exists iceberg.marts.dim_products (
    product_id integer,
    product_name varchar,
    brand varchar,
    category_name varchar,
    parent_category_name varchar,
    root_category_name varchar
);

-- Календарь: year(), quarter(), month(), day_of_week() в Trino возвращают bigint.
create table if not exists iceberg.marts.dim_dates (
    order_date date,
    year bigint,
    quarter bigint,
    month bigint,
    day_of_week bigint,
    is_weekend boolean
);
