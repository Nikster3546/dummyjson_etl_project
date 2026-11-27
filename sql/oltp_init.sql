CREATE TABLE orders (
    order_id bigserial PRIMARY KEY, customer_id int NOT NULL, order_date date NOT NULL,
    status text NOT NULL, total_amount numeric(12,2) NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE order_items (
    item_id bigserial PRIMARY KEY, order_id bigint NOT NULL REFERENCES orders,
    line_no int NOT NULL, product_id int NOT NULL, quantity int NOT NULL,
    price_usd numeric(12,2) NOT NULL, discount_pct numeric(5,2) NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now());
CREATE INDEX ix_orders_updated ON orders (updated_at);
CREATE INDEX ix_items_updated ON order_items (updated_at);

CREATE FUNCTION touch_updated_at() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN NEW.updated_at := now(); RETURN NEW; END $$;
CREATE TRIGGER trg_orders_upd BEFORE UPDATE ON orders FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
CREATE TRIGGER trg_items_upd BEFORE UPDATE ON order_items FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
