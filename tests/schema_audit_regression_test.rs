//! Regression tests for schema DDL parser and SchemaGraph audit findings.

use sql_splitter::schema::{ColumnType, SchemaBuilder, SchemaGraph};

#[test]
fn alter_table_adds_primary_key_and_unique_constraints() {
    let mut builder = SchemaBuilder::new();
    builder.parse_create_table(
        "CREATE TABLE public.users (id integer NOT NULL, email text NOT NULL);",
    );
    builder.parse_alter_table(
        "ALTER TABLE ONLY public.users ADD CONSTRAINT users_pkey PRIMARY KEY (id);",
    );
    builder.parse_alter_table(
        "ALTER TABLE ONLY public.users ADD CONSTRAINT users_email_key UNIQUE (email);",
    );
    let schema = builder.build();
    let users = schema.get_table("public.users").expect("users table");
    assert_eq!(users.primary_key.len(), 1);
    assert!(users.columns[0].is_primary_key);
    assert!(users.columns[1].is_unique);
    assert_eq!(users.unique_constraints.len(), 1);
}

#[test]
fn mssql_bracketed_column_types_and_clustered_pk_asc() {
    let ddl = r#"
        CREATE TABLE [dbo].[orders](
            [id] [int] IDENTITY(1,1) NOT NULL,
            [user_id] [int] NOT NULL,
            [name] [nvarchar](255) NULL,
            CONSTRAINT [PK_orders] PRIMARY KEY CLUSTERED ([id] ASC)
        ) ON [PRIMARY];
    "#;
    let mut builder = SchemaBuilder::new();
    builder.parse_create_table(ddl);
    let schema = builder.build();
    let orders = schema.get_table("dbo.orders").expect("orders table");
    assert_eq!(orders.columns.len(), 3);
    assert_eq!(orders.columns[0].name, "id");
    assert_eq!(orders.columns[0].col_type, ColumnType::Int);
    assert!(orders.columns[0].is_identity);
    assert!(orders.columns[0].is_primary_key);
    assert_eq!(orders.primary_key.len(), 1);
    assert_eq!(orders.columns[2].name, "name");
    assert_eq!(orders.columns[2].col_type, ColumnType::Text);
    // Must not create a bogus inline index named "CLUSTERED".
    assert!(
        orders
            .indexes
            .iter()
            .all(|i| !i.name.eq_ignore_ascii_case("CLUSTERED")),
        "unexpected CLUSTERED index: {:?}",
        orders.indexes
    );
}

#[test]
fn inline_column_references_and_omitted_target_columns() {
    let mut builder = SchemaBuilder::new();
    builder.parse_create_table("CREATE TABLE public.users (id INT PRIMARY KEY);");
    builder.parse_create_table(
        "CREATE TABLE public.orders (id INT PRIMARY KEY, user_id INT REFERENCES users(id));",
    );
    builder.parse_create_table(
        "CREATE TABLE public.items (id INT PRIMARY KEY, order_id INT, FOREIGN KEY (order_id) REFERENCES public.orders);",
    );
    let schema = builder.build();

    let users_id = schema.get_table_id("public.users").unwrap();
    let orders = schema.get_table("public.orders").unwrap();
    assert_eq!(orders.foreign_keys.len(), 1);
    assert_eq!(orders.foreign_keys[0].referenced_table_id, Some(users_id));
    assert_eq!(orders.foreign_keys[0].column_names, vec!["user_id"]);

    let orders_id = schema.get_table_id("public.orders").unwrap();
    let items = schema.get_table("public.items").unwrap();
    assert_eq!(items.foreign_keys.len(), 1);
    assert_eq!(items.foreign_keys[0].referenced_table_id, Some(orders_id));
    assert_eq!(items.foreign_keys[0].referenced_columns, vec!["id"]);
}

#[test]
fn unlogged_temp_tables_constraint_named_column_and_tight_parens() {
    let mut builder = SchemaBuilder::new();
    builder.parse_create_table(
        "CREATE UNLOGGED TABLE public.sessions (id INT PRIMARY KEY, constraint_id INT, a INT, b INT, UNIQUE(a, b), CHECK(a > 0));",
    );
    let schema = builder.build();
    let sessions = schema.get_table("public.sessions").expect("sessions table");
    assert!(sessions.get_column("constraint_id").is_some());
    assert_eq!(sessions.unique_constraints.len(), 1);
    assert_eq!(sessions.check_constraints.len(), 1);
}

#[test]
fn column_type_mssql_and_varbinary_160() {
    assert_eq!(
        ColumnType::from_sql_type("uniqueidentifier"),
        ColumnType::Uuid
    );
    assert_eq!(
        ColumnType::from_sql_type("datetime2(7)"),
        ColumnType::DateTime
    );
    assert_eq!(
        ColumnType::from_sql_type("datetimeoffset(7)"),
        ColumnType::DateTime
    );
    assert_eq!(
        ColumnType::from_sql_type("smalldatetime"),
        ColumnType::DateTime
    );
    assert_eq!(ColumnType::from_sql_type("smallmoney"), ColumnType::Decimal);
    assert_eq!(ColumnType::from_sql_type("binary(16)"), ColumnType::Uuid);
    assert!(matches!(
        ColumnType::from_sql_type("varbinary(160)"),
        ColumnType::Other(_)
    ));
}

#[test]
fn topo_sort_keeps_acyclic_descendants_of_cycle_in_parent_before_child_order() {
    let mut builder = SchemaBuilder::new();
    // D declared before C; cycle A <-> B, acyclic chain B <- C <- D.
    builder.parse_create_table(
        "CREATE TABLE d (id INT PRIMARY KEY, c_id INT, FOREIGN KEY (c_id) REFERENCES c(id));",
    );
    builder.parse_create_table(
        "CREATE TABLE c (id INT PRIMARY KEY, b_id INT, FOREIGN KEY (b_id) REFERENCES b(id));",
    );
    builder.parse_create_table(
        "CREATE TABLE a (id INT PRIMARY KEY, b_id INT, FOREIGN KEY (b_id) REFERENCES b(id));",
    );
    builder.parse_create_table(
        "CREATE TABLE b (id INT PRIMARY KEY, a_id INT, FOREIGN KEY (a_id) REFERENCES a(id));",
    );
    let schema = builder.build();
    let a_id = schema.get_table_id("a").unwrap();
    let b_id = schema.get_table_id("b").unwrap();
    let c_id = schema.get_table_id("c").unwrap();
    let d_id = schema.get_table_id("d").unwrap();
    let graph = SchemaGraph::from_schema(schema);
    let topo = graph.topo_sort();

    // Only A and B are actually in a cycle.
    assert!(topo.cyclic_tables.contains(&a_id));
    assert!(topo.cyclic_tables.contains(&b_id));
    assert!(!topo.cyclic_tables.contains(&c_id));
    assert!(!topo.cyclic_tables.contains(&d_id));

    // In the emitted order, C must come before D.
    let pos_c = topo.order.iter().position(|&id| id == c_id).unwrap();
    let pos_d = topo.order.iter().position(|&id| id == d_id).unwrap();
    assert!(pos_c < pos_d);
}
