-- サンプルテーブル: orders
CREATE TABLE IF NOT EXISTS orders (
    id          SERIAL PRIMARY KEY,
    customer_id INTEGER      NOT NULL,
    product     VARCHAR(255) NOT NULL,
    quantity    INTEGER      NOT NULL DEFAULT 1,
    amount      NUMERIC(10, 2) NOT NULL,
    status      VARCHAR(50)  NOT NULL DEFAULT 'pending',
    created_at  TIMESTAMP    NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMP    NOT NULL DEFAULT NOW()
);

-- updated_at を自動更新するトリガー関数
CREATE OR REPLACE FUNCTION update_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER orders_updated_at
    BEFORE UPDATE ON orders
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at();

-- サンプルデータ
INSERT INTO orders (customer_id, product, quantity, amount, status) VALUES
    (1, 'Widget A', 2,  29.98, 'completed'),
    (2, 'Widget B', 1,  19.99, 'pending'),
    (3, 'Gadget X', 5, 149.95, 'completed'),
    (1, 'Gadget Y', 1,  49.99, 'shipped'),
    (4, 'Widget A', 3,  44.97, 'pending');
