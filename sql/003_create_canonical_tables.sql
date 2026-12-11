CREATE TABLE merchants (
	merchant_id VARCHAR(100) PRIMARY KEY,
	merchant_name VARCHAR(255) NOT NULL,
	is_active BOOLEAN NOT NULL DEFAULT TRUE,
	created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE data_sources (
	source_id VARCHAR(100) PRIMARY KEY,
	merchant_id VARCHAR(100) NOT NULL,
	source_name VARCHAR(255) NOT NULL,
	provider VARCHAR(100) NOT NULL,
	source_type VARCHAR(20) NOT NULL,
	is_active BOOLEAN NOT NULL DEFAULT TRUE,
	created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

	FOREIGN KEY (merchant_id)
		REFERENCES merchants(merchant_id),

	CHECK (source_type IN ('API', 'CSV', 'DATABASE', 'JSON')),

	UNIQUE (merchant_id, source_id)
);

CREATE TABLE orders (
	order_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	merchant_id VARCHAR(100) NOT NULL,
	source_id VARCHAR(100) NOT NULL,
	source_order_id VARCHAR(255) NOT NULL,
	external_reference VARCHAR(255),

	total_amount NUMERIC(18,2) NOT NULL,
	total_paid_amount NUMERIC(18,2),
	currency CHAR(3) NOT NULL,

	status VARCHAR(50) NOT NULL,
	status_detail VARCHAR(100),

	source_created_at TIMESTAMPTZ NOT NULL,
	source_updated_at TIMESTAMPTZ NOT NULL,
	ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

	FOREIGN KEY (merchant_id, source_id)
		REFERENCES data_sources(merchant_id, source_id),

	UNIQUE (merchant_id, source_id, source_order_id),
	UNIQUE (merchant_id, source_id, order_id),

	CHECK (total_amount >= 0),
	CHECK (total_paid_amount >= 0),
	CHECK (total_paid_amount <= total_amount),
	CHECK (source_updated_at >= source_created_at)
);

CREATE TABLE payments (
	transaction_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	merchant_id VARCHAR(100) NOT NULL,
	source_id VARCHAR(100) NOT NULL,
	order_id BIGINT NOT NULL,
	source_transaction_id VARCHAR(255) NOT NULL,
	reference_id VARCHAR(255),

	amount NUMERIC(18,2) NOT NULL,
	paid_amount NUMERIC(18,2),
	fee_amount NUMERIC(18,2),
	net_amount NUMERIC(18,2),

	status VARCHAR(50) NOT NULL,
	status_detail VARCHAR(100),

	payment_method_id VARCHAR(100),
	payment_method_type VARCHAR(50),
	installments INTEGER,
	installment_amount NUMERIC(18,2),

	source_updated_at TIMESTAMPTZ NOT NULL,
	ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

	FOREIGN KEY (merchant_id, source_id, order_id)
		REFERENCES orders(merchant_id, source_id, order_id),

	UNIQUE (merchant_id, source_id, source_transaction_id),

	CHECK (amount >= 0),
	CHECK (paid_amount >= 0),
	CHECK (paid_amount <= amount),
	CHECK (installments >= 1),
	CHECK (installment_amount >= 0)
);