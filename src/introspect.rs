//! The explorer, from Oracle's `ALL_*` views: what the logged-in user may see. Every name is
//! bound as a parameter (`:1`, `:2`), never written into the query's text.
//!
//! Oracle's schemas are its users. A schema is a system one when Oracle maintains it
//! (`ORACLE_MAINTAINED = 'Y'`, Oracle 12.1 and later, which is also the thin driver's floor).
//! Tables that hold a materialized view's rows, the recycle bin (`BIN$…`), nested tables and
//! the secondary tables of domain indexes are not shown as tables.

use std::collections::HashMap;

use spelaion_driver_api::{
    ColumnInfo, ConstraintInfo, ConstraintKind, ForeignKeyInfo, IndexInfo, ObjectInfo, ObjectKind,
    ReferencingKey, Result, SchemaColumn, SchemaInfo, TableInfo, check_definition,
};

use crate::exec::map_error;

/// Every row of a catalog query, each cell as text (`None` for NULL).
fn rows(
    conn: &oracledb::Connection,
    sql: &str,
    params: &[&str],
) -> Result<Vec<Vec<Option<String>>>> {
    let binds: Vec<&dyn oracledb::ToDbValue> = params
        .iter()
        .map(|p| p as &dyn oracledb::ToDbValue)
        .collect();
    let cursor = conn.query(sql, &binds).map_err(map_error)?;
    let width = cursor.columns().len();
    let mut out = Vec::new();
    for row in cursor {
        let row = row.map_err(map_error)?;
        let mut cells = Vec::with_capacity(width);
        for i in 0..width {
            cells.push(row.get::<Option<String>>(i).map_err(map_error)?);
        }
        out.push(cells);
    }
    Ok(out)
}

fn text(cell: &Option<String>) -> String {
    cell.clone().unwrap_or_default()
}

pub(crate) fn list_schemas(conn: &oracledb::Connection) -> Result<Vec<SchemaInfo>> {
    Ok(rows(
        conn,
        "select username, oracle_maintained from all_users order by username",
        &[],
    )?
    .iter()
    .map(|r| SchemaInfo {
        name: text(&r[0]),
        system: r[1].as_deref() == Some("Y"),
    })
    .collect())
}

const OBJECTS: &str = "\
select o.object_name, o.object_type, t.num_rows, t.partitioned, c.comments
  from all_objects o
  left join all_tables t on t.owner = o.owner and t.table_name = o.object_name
  left join all_tab_comments c on c.owner = o.owner and c.table_name = o.object_name
 where o.owner = :1
   and o.object_type in ('TABLE', 'VIEW', 'MATERIALIZED VIEW')
   and o.subobject_name is null
   and o.object_name not like 'BIN$%'
   and nvl(t.nested, 'NO') = 'NO'
   and nvl(t.secondary, 'N') = 'N'
   and not (o.object_type = 'TABLE' and exists (
         select 1 from all_mviews m where m.owner = o.owner and m.mview_name = o.object_name))
 order by o.object_name";

pub(crate) fn list_objects(conn: &oracledb::Connection, schema: &str) -> Result<Vec<ObjectInfo>> {
    Ok(rows(conn, OBJECTS, &[schema])?
        .iter()
        .map(|r| ObjectInfo {
            schema: schema.to_string(),
            name: text(&r[0]),
            kind: match (r[1].as_deref(), r[3].as_deref()) {
                (Some("VIEW"), _) => ObjectKind::View,
                (Some("MATERIALIZED VIEW"), _) => ObjectKind::MaterializedView,
                (_, Some("YES")) => ObjectKind::PartitionedTable,
                _ => ObjectKind::Table,
            },
            estimated_rows: r[2].as_deref().and_then(|n| n.parse().ok()),
            comment: r[4].clone(),
        })
        .collect())
}

/// A column's type as written in `CREATE TABLE`, from `ALL_TAB_COLUMNS`.
pub(crate) fn column_type(
    data_type: &str,
    data_length: Option<&str>,
    char_length: Option<&str>,
    char_used: Option<&str>,
    precision: Option<&str>,
    scale: Option<&str>,
) -> String {
    match data_type {
        "VARCHAR2" | "CHAR" => match (char_used, char_length) {
            (Some("C"), Some(n)) => format!("{data_type}({n} CHAR)"),
            _ => format!("{data_type}({})", data_length.unwrap_or("1")),
        },
        "NVARCHAR2" | "NCHAR" => format!("{data_type}({})", char_length.unwrap_or("1")),
        "RAW" => format!("RAW({})", data_length.unwrap_or("1")),
        "NUMBER" => match (precision, scale) {
            (None, None) => "NUMBER".into(),
            (None, Some("0")) => "INTEGER".into(),
            (None, Some(s)) => format!("NUMBER(*,{s})"),
            (Some(p), None | Some("0")) => format!("NUMBER({p})"),
            (Some(p), Some(s)) => format!("NUMBER({p},{s})"),
        },
        "FLOAT" => match precision {
            Some(p) => format!("FLOAT({p})"),
            None => "FLOAT".into(),
        },
        other => other.to_string(),
    }
}

/// A constraint's columns, in their order.
fn constraint_columns(
    conn: &oracledb::Connection,
    schema: &str,
    constraint: &str,
) -> Result<Vec<String>> {
    Ok(rows(
        conn,
        "select column_name from all_cons_columns \
          where owner = :1 and constraint_name = :2 order by position",
        &[schema, constraint],
    )?
    .iter()
    .map(|r| text(&r[0]))
    .collect())
}

pub(crate) fn describe_table(
    conn: &oracledb::Connection,
    schema: &str,
    name: &str,
) -> Result<TableInfo> {
    describe(conn, schema, Some(name))?.pop().ok_or_else(|| {
        spelaion_driver_api::DriverError::Database {
            code: None,
            message: format!("{schema}.{name} is not a table or view this user can see"),
            detail: None,
            hint: None,
            position: None,
        }
    })
}

/// Every table of `schema`, views and materialized views left out, ordered by name, in
/// a few catalog queries (SpelaionDB's SDB-220): one table's without its name, so each is exactly
/// what [`describe_table`] says of it.
pub(crate) fn describe_tables(conn: &oracledb::Connection, schema: &str) -> Result<Vec<TableInfo>> {
    describe(conn, schema, None)
}

type Row = Vec<Option<String>>;

/// `rows` by their first column (a table, a constraint), which is left out. Their order is kept.
fn by_first(rows: Vec<Row>) -> HashMap<String, Vec<Row>> {
    let mut groups: HashMap<String, Vec<Row>> = HashMap::new();
    for mut row in rows {
        let key = text(&row[0]);
        row.drain(..1);
        groups.entry(key).or_default().push(row);
    }
    groups
}

/// The table a foreign key points to and the columns it references, by the referenced
/// constraint's schema and name.
type Referenced = HashMap<(String, String), (String, Vec<String>)>;

/// One table or view (`name`), or every table of the schema.
///
/// The queries read one `ALL_*` view each and are put together here: Oracle takes seconds to
/// parse a join of `ALL_CONSTRAINTS` or `ALL_INDEXES` with another view the first time it sees
/// it, and that is what a person waits for on opening a table (SpelaionDB's SDB-770).
fn describe(
    conn: &oracledb::Connection,
    schema: &str,
    name: Option<&str>,
) -> Result<Vec<TableInfo>> {
    let mut objects = list_objects(conn, schema)?;
    objects.retain(|o| match name {
        Some(name) => o.name == name,
        None => matches!(o.kind, ObjectKind::Table | ObjectKind::PartitionedTable),
    });
    if objects.is_empty() {
        return Ok(Vec::new());
    }
    let mut params = vec![schema];
    params.extend(name);
    // `column` is the query's table name: narrowed to the one asked for, if one was.
    let only = |column: &str| match name {
        Some(_) => format!(" and {column} = :2"),
        None => String::new(),
    };

    let mut columns = by_first(rows(
        conn,
        &format!(
            "select c.table_name, c.column_name, c.data_type, c.data_length, c.char_length, \
                    c.char_used, c.data_precision, c.data_scale, c.nullable, c.data_default, \
                    m.comments \
               from all_tab_columns c \
               left join all_col_comments m \
                 on m.owner = c.owner and m.table_name = c.table_name \
                and m.column_name = c.column_name \
              where c.owner = :1{} \
              order by c.table_name, c.column_id",
            only("c.table_name")
        ),
        &params,
    )?);
    let mut constraints = by_first(rows(
        conn,
        &format!(
            "select table_name, constraint_name, constraint_type, search_condition, generated, \
                    r_owner, r_constraint_name \
               from all_constraints \
              where owner = :1{} and constraint_type in ('P', 'U', 'C', 'R') \
              order by table_name, constraint_name",
            only("table_name")
        ),
        &params,
    )?);
    // By constraint, whose names are unique in a schema.
    let constraint_columns = by_first(rows(
        conn,
        &format!(
            "select constraint_name, column_name from all_cons_columns \
              where owner = :1{} order by constraint_name, position, column_name",
            only("table_name")
        ),
        &params,
    )?);
    let referenced = referenced_keys(conn, schema, name, &constraints, &constraint_columns)?;
    // An index may belong to another schema than its table.
    let mut indexes = by_first(rows(
        conn,
        &format!(
            "select table_name, owner, index_name, uniqueness, join_index from all_indexes \
              where table_owner = :1{} and index_type not like 'LOB%' \
              order by table_name, index_name, owner",
            only("table_name")
        ),
        &params,
    )?);
    let mut index_columns: HashMap<(String, String), Vec<String>> = HashMap::new();
    for row in rows(
        conn,
        &format!(
            "select index_owner, index_name, column_name from all_ind_columns \
              where table_owner = :1{} order by index_owner, index_name, column_position",
            only("table_name")
        ),
        &params,
    )? {
        index_columns
            .entry((text(&row[0]), text(&row[1])))
            .or_default()
            .extend(row[2].clone());
    }
    // A bitmap join index is on one table and its columns are of others, in any schema, which is
    // where `ALL_IND_COLUMNS` lists them: read by the index's name. They are few.
    for index in indexes.values().flatten() {
        if index[3].as_deref() == Some("YES") {
            let (owner, index) = (text(&index[0]), text(&index[1]));
            let columns = rows(
                conn,
                "select column_name from all_ind_columns \
                  where index_owner = :1 and index_name = :2 order by column_position",
                &[&owner, &index],
            )?
            .iter()
            .map(|r| text(&r[0]))
            .collect();
            index_columns.insert((owner, index), columns);
        }
    }

    Ok(objects
        .into_iter()
        .map(|object| {
            let of = |groups: &mut HashMap<String, Vec<Row>>| {
                groups.remove(&object.name).unwrap_or_default()
            };
            let columns = table_columns(&of(&mut columns));
            let keys = table_constraints(&of(&mut constraints), &constraint_columns, &referenced);
            let indexes = table_indexes(
                schema,
                &object.name,
                &of(&mut indexes),
                &index_columns,
                keys.primary_key_name.as_deref(),
            );
            TableInfo {
                object,
                columns,
                primary_key: keys.primary_key,
                indexes,
                foreign_keys: keys.foreign_keys,
                constraints: keys.constraints,
            }
        })
        .collect())
}

/// What the foreign keys among `constraints` point to. A key this user may not see is left out.
fn referenced_keys(
    conn: &oracledb::Connection,
    schema: &str,
    name: Option<&str>,
    constraints: &HashMap<String, Vec<Row>>,
    constraint_columns: &HashMap<String, Vec<Row>>,
) -> Result<Referenced> {
    let mut referenced = Referenced::new();
    let mut missing: Vec<(String, String)> = Vec::new();
    for c in constraints.values().flatten() {
        if c[1].as_deref() == Some("R") {
            missing.push((text(&c[4]), text(&c[5])));
        }
    }
    if missing.is_empty() {
        return Ok(referenced);
    }
    missing.sort();
    missing.dedup();
    // The keys of the tables just read.
    for (table, rows) in constraints {
        for c in rows {
            if matches!(c[1].as_deref(), Some("P" | "U")) {
                let constraint = text(&c[0]);
                let columns = constraint_columns
                    .get(&constraint)
                    .map(|rows| rows.iter().map(|r| text(&r[0])).collect())
                    .unwrap_or_default();
                referenced.insert((schema.to_string(), constraint), (table.clone(), columns));
            }
        }
    }
    missing.retain(|key| !referenced.contains_key(key));
    if missing.is_empty() {
        return Ok(referenced);
    }
    if name.is_some() {
        // One table has few foreign keys: two small queries for each.
        for (owner, constraint) in missing {
            let table = rows(
                conn,
                "select table_name from all_constraints where owner = :1 and constraint_name = :2",
                &[&owner, &constraint],
            )?;
            if let Some(table) = table.first() {
                let columns = self::constraint_columns(conn, &owner, &constraint)?;
                referenced.insert((owner, constraint), (text(&table[0]), columns));
            }
        }
        return Ok(referenced);
    }
    // A schema may have any number of keys to other schemas: one query for all of them.
    for row in rows(
        conn,
        "select k.owner, k.constraint_name, k.table_name, c.column_name \
           from (select distinct r_owner, r_constraint_name from all_constraints \
                  where owner = :1 and constraint_type = 'R' and r_owner <> owner) f \
           join all_constraints k \
             on k.owner = f.r_owner and k.constraint_name = f.r_constraint_name \
           left join all_cons_columns c \
             on c.owner = k.owner and c.constraint_name = k.constraint_name \
          order by k.owner, k.constraint_name, c.position",
        &[schema],
    )? {
        referenced
            .entry((text(&row[0]), text(&row[1])))
            .or_insert_with(|| (text(&row[2]), Vec::new()))
            .1
            .extend(row[3].clone());
    }
    Ok(referenced)
}

fn table_columns(rows: &[Row]) -> Vec<ColumnInfo> {
    rows.iter()
        .map(|r| ColumnInfo {
            name: text(&r[0]),
            native_type: column_type(
                &text(&r[1]),
                r[2].as_deref(),
                r[3].as_deref(),
                r[4].as_deref(),
                r[5].as_deref(),
                r[6].as_deref(),
            ),
            nullable: r[7].as_deref() != Some("N"),
            default: r[8]
                .as_deref()
                .map(str::trim)
                .filter(|d| !d.is_empty() && !d.eq_ignore_ascii_case("null"))
                .map(str::to_string),
            comment: r[9].clone(),
        })
        .collect()
}

/// What a table's constraints say of it.
#[derive(Default)]
struct Keys {
    primary_key: Vec<String>,
    /// The primary key's constraint: Oracle names its index after it.
    primary_key_name: Option<String>,
    foreign_keys: Vec<ForeignKeyInfo>,
    constraints: Vec<ConstraintInfo>,
}

fn table_constraints(
    rows: &[Row],
    constraint_columns: &HashMap<String, Vec<Row>>,
    referenced: &Referenced,
) -> Keys {
    let mut keys = Keys::default();
    for c in rows {
        let constraint = text(&c[0]);
        let columns: Vec<String> = constraint_columns
            .get(&constraint)
            .map(|rows| rows.iter().map(|r| text(&r[0])).collect())
            .unwrap_or_default();
        match c[1].as_deref() {
            Some("P") => {
                keys.constraints.push(ConstraintInfo {
                    name: Some(constraint.clone()),
                    kind: ConstraintKind::PrimaryKey,
                    columns: columns.clone(),
                    definition: format!("PRIMARY KEY ({})", quoted(&columns)),
                });
                keys.primary_key = columns;
                keys.primary_key_name = Some(constraint);
            }
            Some("U") => keys.constraints.push(ConstraintInfo {
                name: Some(constraint),
                definition: format!("UNIQUE ({})", quoted(&columns)),
                kind: ConstraintKind::Unique,
                columns,
            }),
            Some("C") => {
                let condition = text(&c[2]);
                // `"A" IS NOT NULL`, which Oracle generates for every NOT NULL column, is
                // already the column's nullability.
                let not_null = c[3].as_deref() == Some("GENERATED NAME")
                    && columns.len() == 1
                    && condition.trim() == format!("\"{}\" IS NOT NULL", columns[0]);
                if !not_null {
                    keys.constraints.push(ConstraintInfo {
                        name: Some(constraint),
                        kind: ConstraintKind::Check,
                        columns,
                        definition: check_definition(&condition),
                    });
                }
            }
            Some("R") => {
                // Nothing when this user may not see the referenced table.
                let referenced_schema = text(&c[4]);
                let (referenced_table, referenced_columns) = referenced
                    .get(&(referenced_schema.clone(), text(&c[5])))
                    .cloned()
                    .unwrap_or_default();
                keys.foreign_keys.push(ForeignKeyInfo {
                    name: constraint,
                    columns,
                    referenced_schema,
                    referenced_table,
                    referenced_columns,
                });
            }
            _ => {}
        }
    }
    keys
}

fn table_indexes(
    schema: &str,
    name: &str,
    rows: &[Row],
    index_columns: &HashMap<(String, String), Vec<String>>,
    primary_key: Option<&str>,
) -> Vec<IndexInfo> {
    rows.iter()
        .map(|row| {
            let (owner, index) = (text(&row[0]), text(&row[1]));
            let unique = row[2].as_deref() == Some("UNIQUE");
            let columns = index_columns
                .get(&(owner, index.clone()))
                .map_or(&[][..], Vec::as_slice);
            IndexInfo {
                primary: primary_key == Some(index.as_str()),
                definition: format!(
                    "CREATE {}INDEX \"{}\" ON \"{}\".\"{}\" ({})",
                    if unique { "UNIQUE " } else { "" },
                    index.replace('"', "\"\""),
                    schema.replace('"', "\"\""),
                    name.replace('"', "\"\""),
                    quoted(columns)
                ),
                name: index,
                unique,
            }
        })
        .collect()
}

/// Column names quoted and separated by commas.
fn quoted(columns: &[String]) -> String {
    columns
        .iter()
        .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The foreign keys of every table that point to `schema.name`: `describe_table`'s foreign
/// keys seen from the other side.
pub(crate) fn list_referencing_keys(
    conn: &oracledb::Connection,
    schema: &str,
    name: &str,
) -> Result<Vec<ReferencingKey>> {
    let mut out = Vec::new();
    for r in rows(
        conn,
        "select f.owner, f.table_name, f.constraint_name, f.r_owner, f.r_constraint_name \
           from all_constraints f \
           join all_constraints k on k.owner = f.r_owner and k.constraint_name = f.r_constraint_name \
          where f.constraint_type = 'R' and k.owner = :1 and k.table_name = :2 \
          order by f.owner, f.table_name, f.constraint_name",
        &[schema, name],
    )? {
        let (owner, constraint) = (text(&r[0]), text(&r[2]));
        out.push(ReferencingKey {
            columns: constraint_columns(conn, &owner, &constraint)?,
            referenced_columns: constraint_columns(conn, &text(&r[3]), &text(&r[4]))?,
            schema: owner,
            table: text(&r[1]),
            name: constraint,
        });
    }
    Ok(out)
}

/// Every column of a schema's tables and views in one query (metadata search).
pub(crate) fn list_columns(conn: &oracledb::Connection, schema: &str) -> Result<Vec<SchemaColumn>> {
    Ok(rows(
        conn,
        "select table_name, column_name, data_type, data_length, char_length, char_used, \
                data_precision, data_scale \
           from all_tab_columns where owner = :1 and table_name not like 'BIN$%' \
          order by table_name, column_id",
        &[schema],
    )?
    .iter()
    .map(|r| SchemaColumn {
        table: text(&r[0]),
        name: text(&r[1]),
        native_type: column_type(
            &text(&r[2]),
            r[3].as_deref(),
            r[4].as_deref(),
            r[5].as_deref(),
            r[6].as_deref(),
            r[7].as_deref(),
        ),
    })
    .collect())
}

#[cfg(test)]
mod tests {
    use super::column_type;

    #[test]
    fn column_types_are_written_as_create_table_does() {
        let t = |dt, len, clen, used, p, s| column_type(dt, len, clen, used, p, s);
        assert_eq!(
            t("VARCHAR2", Some("20"), Some("20"), Some("B"), None, None),
            "VARCHAR2(20)"
        );
        assert_eq!(
            t("VARCHAR2", Some("80"), Some("20"), Some("C"), None, None),
            "VARCHAR2(20 CHAR)"
        );
        assert_eq!(
            t("NVARCHAR2", Some("40"), Some("20"), Some("C"), None, None),
            "NVARCHAR2(20)"
        );
        assert_eq!(t("NUMBER", Some("22"), None, None, None, None), "NUMBER");
        assert_eq!(
            t("NUMBER", Some("22"), None, None, None, Some("0")),
            "INTEGER"
        );
        assert_eq!(
            t("NUMBER", Some("22"), None, None, Some("10"), Some("0")),
            "NUMBER(10)"
        );
        assert_eq!(
            t("NUMBER", Some("22"), None, None, Some("10"), Some("2")),
            "NUMBER(10,2)"
        );
        assert_eq!(
            t("FLOAT", Some("22"), None, None, Some("126"), None),
            "FLOAT(126)"
        );
        assert_eq!(t("RAW", Some("16"), None, None, None, None), "RAW(16)");
        assert_eq!(
            t("TIMESTAMP(6)", Some("11"), None, None, None, Some("6")),
            "TIMESTAMP(6)"
        );
    }
}
