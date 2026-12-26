use std::rc::Rc;

use spacetimedb_data_structures::map::HashMap;
use spacetimedb_lib::identity::AuthCtx;
use spacetimedb_primitives::TableId;
use spacetimedb_sql_parser::ast::BinOp;

use crate::{
    check::{parse_and_type_sub, SchemaView},
    expr::{AggType, Expr, FieldProject, LeftDeepJoin, ProjectList, ProjectName, RelExpr, Relvar, RelvarName},
};

/// The main driver of RLS resolution for subscription queries.
/// Mainly a wrapper around [resolve_views_for_expr].
pub fn resolve_views_for_sub(
    tx: &impl SchemaView,
    expr: ProjectName,
    auth: &AuthCtx,
    has_param: &mut bool,
) -> anyhow::Result<Vec<ProjectName>> {
    // RLS does not apply to the database owner
    if auth.bypass_rls() {
        return Ok(vec![expr]);
    }

    let Some(return_name) = expr.return_name().cloned() else {
        anyhow::bail!("Could not determine return type during RLS resolution")
    };

    // Unwrap the underlying `RelExpr`
    let expr = match expr {
        ProjectName::None(expr) | ProjectName::Some(expr, _) => expr,
    };

    resolve_views_for_expr(
        tx,
        expr,
        // Do not ignore the return table when checking for RLS rules
        None,
        // Resolve list is empty as we are not yet resolving any RLS rules
        Rc::new(ResolveList::None),
        has_param,
        &mut 0,
        auth,
    )
    .map(|fragments| {
        fragments
            .into_iter()
            // The expanded fragments could be join trees,
            // so wrap each of them in an outer project.
            .map(|expr| ProjectName::Some(expr, return_name.clone()))
            .collect()
    })
}

/// The main driver of RLS resolution for sql queries.
/// Mainly a wrapper around [resolve_views_for_expr].
pub fn resolve_views_for_sql(tx: &impl SchemaView, expr: ProjectList, auth: &AuthCtx) -> anyhow::Result<ProjectList> {
    // RLS does not apply to the database owner
    if auth.bypass_rls() {
        return Ok(expr);
    }
    // The subscription language is a subset of the sql language.
    // Use the subscription helper if this is a compliant expression.
    // Use the generic resolver otherwise.
    let resolve_for_sub = |expr| resolve_views_for_sub(tx, expr, auth, &mut false);
    let resolve_for_sql = |expr| {
        resolve_views_for_expr(
            // Use all default values
            tx,
            expr,
            None,
            Rc::new(ResolveList::None),
            &mut false,
            &mut 0,
            auth,
        )
    };
    match expr {
        ProjectList::Limit(expr, n) => Ok(ProjectList::Limit(Box::new(resolve_views_for_sql(tx, *expr, auth)?), n)),
        ProjectList::Name(exprs) => Ok(ProjectList::Name(
            exprs
                .into_iter()
                .map(resolve_for_sub)
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .flatten()
                .collect(),
        )),
        ProjectList::List(exprs, fields) => Ok(ProjectList::List(
            exprs
                .into_iter()
                .map(resolve_for_sql)
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .flatten()
                .collect(),
            fields,
        )),
        ProjectList::Agg(exprs, AggType::Count, name, ty) => Ok(ProjectList::Agg(
            exprs
                .into_iter()
                .map(resolve_for_sql)
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .flatten()
                .collect(),
            AggType::Count,
            name,
            ty,
        )),
    }
}

/// In how many ways may the RLS rules of a query's tables be combined?
///
/// Rules are alternatives. A table with two of them stands for a union of two expressions,
/// and joining three such tables for a union of eight.
const MAX_COMBINATIONS: usize = 1_024;

/// A list for detecting cycles during RLS resolution.
enum ResolveList {
    None,
    Some(TableId, Rc<ResolveList>),
}

impl ResolveList {
    fn new(table_id: TableId, list: Rc<Self>) -> Rc<Self> {
        Rc::new(Self::Some(table_id, list))
    }

    fn contains(&self, table_id: &TableId) -> bool {
        match self {
            Self::None => false,
            Self::Some(id, suffix) if id != table_id => suffix.contains(table_id),
            Self::Some(..) => true,
        }
    }
}

/// The main utility responsible for view resolution.
///
/// But what is view resolution and why do we need it?
///
/// A view is a named query that can be referenced as though it were just a regular table.
/// In SpacetimeDB, Row Level Security (RLS) is implemented using views.
/// We must resolve/expand these views in order to guarantee the correct access controls.
///
/// Before we discuss the implementation, a quick word on `return_table_id`.
///
/// Why do we care about it?
/// What does it mean for it to be `None`?
///
/// If this IS NOT a user query, it must be a view definition.
/// In SpacetimeDB this means we're expanding an RLS filter.
/// RLS filters cannot be self-referential, meaning that within a filter,
/// we cannot recursively expand references to its return table.
///
/// However, a `None` value implies that this expression is a user query,
/// and so we should attempt to expand references to the return table.
///
/// Now back to the implementation.
///
/// Take the following join tree as an example:
/// ```text
///     x
///    / \
///   x   c
///  / \
/// a   b
/// ```
///
/// Let's assume b is a view with the following structure:
/// ```text
///     x
///    / \
///   x   f
///  / \
/// d   e
/// ```
///
/// Logically we just want to expand the tree like so:
/// ```text
///     x
///    / \
///   x   c
///  / \
/// a   x
///    / \
///   x   f
///  / \
/// d   e
/// ```
///
/// However the join trees at this level are left deep.
/// To maintain this invariant, the correct expansion would be:
/// ```text
///         x
///        / \
///       x   c
///      / \
///     x   f
///    / \
///   x   e
///  / \
/// a   d
/// ```
///
/// That is, the subtree whose root is the left sibling of the node being expanded,
/// i.e. the subtree rooted at `a` in the above example,
/// must be pushed below the leftmost leaf node of the view expansion.
fn resolve_views_for_expr(
    tx: &impl SchemaView,
    view: RelExpr,
    return_table_id: Option<TableId>,
    resolving: Rc<ResolveList>,
    has_param: &mut bool,
    next_name: &mut u32,
    auth: &AuthCtx,
) -> anyhow::Result<Vec<RelExpr>> {
    let is_return_table = |relvar: &Relvar| return_table_id.is_some_and(|id| relvar.schema.table_id == id);

    // Collect the table ids queried by this view.
    // Ignore the id of the return table, since RLS views cannot be recursive.
    let mut names = vec![];
    view.visit(&mut |expr| match expr {
        RelExpr::RelVar(rhs)
        | RelExpr::LeftDeepJoin(LeftDeepJoin { rhs, .. })
        | RelExpr::EqJoin(LeftDeepJoin { rhs, .. }, ..)
            if !is_return_table(rhs) =>
        {
            names.push((rhs.schema.table_id, rhs.alias.clone()));
        }
        _ => {}
    });

    // Are we currently resolving any of them?
    if let Some(table_id) = names
        .iter()
        .map(|(table_id, _)| table_id)
        .find(|table_id| resolving.contains(table_id))
    {
        anyhow::bail!("Discovered cyclic dependency when resolving RLS rules for table id `{table_id}`");
    }

    let return_name = |expr: &ProjectName| {
        expr.return_name()
            .map(|name| name.to_owned())
            .ok_or_else(|| anyhow::anyhow!("Could not resolve table reference in RLS filter"))
    };

    let mut view_def_fragments = vec![];

    for (table_id, alias) in names {
        let mut view_fragments = vec![];

        for sql in tx.rls_rules_for_table(table_id)? {
            // Parse and type check the RLS filter
            let (expr, is_parameterized) = parse_and_type_sub(&sql, tx, auth)?;

            // Are any of the RLS rules parameterized?
            *has_param = *has_param || is_parameterized;

            // We need to know which relvar is being returned for alpha-renaming
            let return_name = return_name(&expr)?;

            // Resolve views within the RLS filter itself
            let fragments = resolve_views_for_expr(
                tx,
                expr.unwrap(),
                Some(table_id),
                ResolveList::new(table_id, resolving.clone()),
                has_param,
                next_name,
                auth,
            )?;

            // Run alpha conversion on each view definition
            alpha_rename_fragments(
                // The revlar returned from the inner expression
                &return_name,
                // Its corresponding alias in the outer expression
                &alias,
                fragments,
                &mut view_fragments,
                next_name,
            );
        }

        if !view_fragments.is_empty() {
            view_def_fragments.push((table_id, alias, view_fragments));
        }
    }

    /// After we collect all the necessary view definitions and run alpha conversion,
    /// this function handles the actual replacement of the view with its definition.
    fn expand_views(expr: RelExpr, view_def_fragments: &[(TableId, RelvarName, Vec<RelExpr>)], out: &mut Vec<RelExpr>) {
        match view_def_fragments {
            [] => out.push(expr),
            [(table_id, alias, fragments), view_def_fragments @ ..] => {
                for fragment in fragments {
                    let expanded = expand_leaf(expr.clone(), *table_id, alias, fragment);
                    expand_views(expanded, view_def_fragments, out);
                }
            }
        }
    }

    // There is a resolved expression for each way to choose one fragment of every view
    let combinations = view_def_fragments
        .iter()
        .fold(1usize, |n, (_, _, fragments)| n.saturating_mul(fragments.len()));
    if combinations > MAX_COMBINATIONS {
        anyhow::bail!("Too many joins of tables with RLS rules: they combine in {combinations} ways, and the limit is {MAX_COMBINATIONS}");
    }

    let mut resolved = vec![];
    expand_views(view, &view_def_fragments, &mut resolved);
    Ok(resolved)
}

/// This is the main driver of alpha conversion.
///
/// For each expression that we alpha convert,
/// we replace the names that the filter states with [`RelvarName::Filter`]s
/// whose numbers are not used anywhere else in the statement,
/// with the one exception being the name of the return table.
/// The return table is aliased in the outer expression,
/// and so we use the same alias in the inner expression.
///
/// Names that already are [`RelvarName::Filter`]s come from a filter within this filter.
/// They are unique, and so they stay as they are.
///
/// Ex.
///
/// Let `v` be a view defined as:
/// ```sql
/// SELECT r.* FROM r JOIN s ON r.id = s.id
/// ```
///
/// Take the following user query:
/// ```sql
/// SELECT t.* FROM v JOIN t ON v.id = t.id WHERE v.x = 0
/// ```
///
/// After alpha conversion, the expansion becomes the following,
/// where `#1` stands for `RelvarName::Filter(1)`:
/// ```sql
/// SELECT t.*
/// FROM r AS v
/// JOIN s AS #1  ON v.id = #1.id
/// JOIN t AS t   ON t.id = v.id WHERE v.x = 0
/// ```
fn alpha_rename_fragments(
    return_name: &RelvarName,
    outer_alias: &RelvarName,
    inputs: Vec<RelExpr>,
    output: &mut Vec<RelExpr>,
    next_name: &mut u32,
) {
    for mut fragment in inputs {
        let mut renamed = HashMap::default();
        alpha_rename(&mut fragment, &mut |name| match name {
            name if name == return_name => outer_alias.clone(),
            RelvarName::Filter(_) => name.clone(),
            RelvarName::Stated(stated) => RelvarName::Filter(*renamed.entry(stated.clone()).or_insert_with(|| {
                *next_name += 1;
                *next_name
            })),
        });
        output.push(fragment);
    }
}

/// When expanding a view, we must do an alpha conversion on the view definition.
/// This involves renaming the table aliases before replacing the view reference.
fn alpha_rename(expr: &mut RelExpr, f: &mut impl FnMut(&RelvarName) -> RelvarName) {
    /// Helper for renaming a relvar
    fn rename(relvar: &mut Relvar, f: &mut impl FnMut(&RelvarName) -> RelvarName) {
        relvar.alias = f(&relvar.alias);
    }
    /// Helper for renaming a field reference
    fn rename_field(field: &mut FieldProject, f: &mut impl FnMut(&RelvarName) -> RelvarName) {
        field.table = f(&field.table);
    }
    expr.visit_mut(&mut |expr| match expr {
        RelExpr::RelVar(rhs) | RelExpr::LeftDeepJoin(LeftDeepJoin { rhs, .. }) => {
            rename(rhs, f);
        }
        RelExpr::EqJoin(LeftDeepJoin { rhs, .. }, a, b) => {
            rename(rhs, f);
            rename_field(a, f);
            rename_field(b, f);
        }
        RelExpr::Select(_, expr) => {
            expr.visit_mut(&mut |expr| {
                if let Expr::Field(field) = expr {
                    rename_field(field, f);
                }
            });
        }
    });
}

/// Extends a left deep join tree with another.
///
/// Ex.
///
/// Assume `expr` is given by:
/// ```text
///     x
///    / \
///   x   f
///  / \
/// d   e
/// ```
///
/// Assume `with` is given by:
/// ```text
///     x
///    / \
///   x   c
///  / \
/// a   b
/// ```
///
/// This function extends `expr` by pushing `with` to the left-most leaf node:
/// ```text
///           x
///          / \
///         x   f
///        / \
///       x   e
///      / \
///     x   d
///    / \
///   x   c
///  / \
/// a   b
/// ```
fn extend_lhs(expr: RelExpr, with: RelExpr) -> RelExpr {
    match expr {
        RelExpr::RelVar(rhs) => RelExpr::LeftDeepJoin(LeftDeepJoin {
            lhs: Box::new(with),
            rhs,
        }),
        RelExpr::Select(input, expr) => RelExpr::Select(Box::new(extend_lhs(*input, with)), expr),
        RelExpr::LeftDeepJoin(join) => RelExpr::LeftDeepJoin(LeftDeepJoin {
            lhs: Box::new(extend_lhs(*join.lhs, with)),
            ..join
        }),
        RelExpr::EqJoin(join, a, b) => RelExpr::EqJoin(
            LeftDeepJoin {
                lhs: Box::new(extend_lhs(*join.lhs, with)),
                ..join
            },
            a,
            b,
        ),
    }
}

/// Replaces the leaf node determined by `table_id` and `alias` with the subtree `with`.
/// Ensures the expanded tree stays left deep.
fn expand_leaf(expr: RelExpr, table_id: TableId, alias: &RelvarName, with: &RelExpr) -> RelExpr {
    let ok = |relvar: &Relvar| relvar.schema.table_id == table_id && relvar.alias == *alias;
    match expr {
        RelExpr::RelVar(relvar, ..) if ok(&relvar) => with.clone(),
        RelExpr::RelVar(..) => expr,
        RelExpr::Select(input, expr) => RelExpr::Select(Box::new(expand_leaf(*input, table_id, alias, with)), expr),
        RelExpr::LeftDeepJoin(join) if ok(&join.rhs) => extend_lhs(with.clone(), *join.lhs),
        RelExpr::LeftDeepJoin(LeftDeepJoin { lhs, rhs }) => RelExpr::LeftDeepJoin(LeftDeepJoin {
            lhs: Box::new(expand_leaf(*lhs, table_id, alias, with)),
            rhs,
        }),
        RelExpr::EqJoin(join, a, b) if ok(&join.rhs) => RelExpr::Select(
            Box::new(extend_lhs(with.clone(), *join.lhs)),
            Expr::BinOp(BinOp::Eq, Box::new(Expr::Field(a)), Box::new(Expr::Field(b))),
        ),
        RelExpr::EqJoin(LeftDeepJoin { lhs, rhs }, a, b) => RelExpr::EqJoin(
            LeftDeepJoin {
                lhs: Box::new(expand_leaf(*lhs, table_id, alias, with)),
                rhs,
            },
            a,
            b,
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use pretty_assertions as pretty;

    use spacetimedb_data_structures::map::HashSet;
    use spacetimedb_lib::{identity::AuthCtx, AlgebraicType, AlgebraicValue, Identity, ProductType};
    use spacetimedb_primitives::TableId;
    use spacetimedb_sats::raw_identifier::RawIdentifier;
    use spacetimedb_schema::{
        def::ModuleDef,
        schema::{Schema, TableOrViewSchema, TableSchema},
    };
    use spacetimedb_sql_parser::ast::{BinOp, Parameter};

    use crate::{
        check::{parse_and_type_sub, test_utils::build_module_def, SchemaView},
        expr::{Expr, FieldProject, LeftDeepJoin, ProjectName, RelExpr, Relvar, RelvarName},
    };

    use super::resolve_views_for_sub;

    pub struct SchemaViewer(pub ModuleDef);

    impl SchemaView for SchemaViewer {
        fn table_id(&self, name: &str) -> Option<TableId> {
            match name {
                "users" => Some(TableId(0)),
                "admins" => Some(TableId(1)),
                "player" => Some(TableId(2)),
                _ => None,
            }
        }

        fn schema_for_table(&self, table_id: TableId) -> Option<Arc<TableOrViewSchema>> {
            match table_id.idx() {
                0 => Some((TableId(0), "users")),
                1 => Some((TableId(1), "admins")),
                2 => Some((TableId(2), "player")),
                _ => None,
            }
            .and_then(|(table_id, name)| {
                self.0
                    .table(name)
                    .map(|def| Arc::new(TableSchema::from_module_def(&self.0, def, (), table_id)))
                    .map(TableOrViewSchema::from)
                    .map(Arc::new)
            })
        }

        fn rls_rules_for_table(&self, table_id: TableId) -> anyhow::Result<Vec<Box<str>>> {
            match table_id {
                TableId(0) => Ok(vec!["select * from users where identity = :sender".into()]),
                TableId(1) => Ok(vec!["select * from admins where identity = :sender".into()]),
                TableId(2) => Ok(vec![
                    "select player.* from player join users u on player.id = u.id".into(),
                    "select player.* from player join admins".into(),
                ]),
                _ => Ok(vec![]),
            }
        }
    }

    fn module_def() -> ModuleDef {
        build_module_def(vec![
            (
                "users",
                ProductType::from([("identity", AlgebraicType::identity()), ("id", AlgebraicType::U64)]),
            ),
            (
                "admins",
                ProductType::from([("identity", AlgebraicType::identity()), ("id", AlgebraicType::U64)]),
            ),
            (
                "player",
                ProductType::from([("id", AlgebraicType::U64), ("level_num", AlgebraicType::U64)]),
            ),
        ])
    }

    /// Parse, type check, and resolve RLS rules
    fn resolve(sql: &str, tx: &impl SchemaView, auth: &AuthCtx) -> anyhow::Result<Vec<ProjectName>> {
        let (expr, _) = parse_and_type_sub(sql, tx, auth)?;
        resolve_views_for_sub(tx, expr, auth, &mut false)
    }

    #[test]
    fn test_rls_for_owner() -> anyhow::Result<()> {
        let tx = SchemaViewer(module_def());
        let auth = AuthCtx::new(Identity::ONE, Identity::ONE);
        let sql = "select * from users";
        let resolved = resolve(sql, &tx, &auth)?;

        let users_schema = tx.schema("users").unwrap();

        pretty::assert_eq!(
            resolved,
            vec![ProjectName::None(RelExpr::RelVar(Relvar {
                schema: users_schema,
                alias: "users".into(),
                delta: None,
            }))]
        );

        Ok(())
    }

    #[test]
    fn test_rls_for_non_owner() -> anyhow::Result<()> {
        let tx = SchemaViewer(module_def());
        let auth = AuthCtx::new(Identity::ZERO, Identity::ONE);
        let sql = "select * from users";
        let resolved = resolve(sql, &tx, &auth)?;

        let users_schema = tx.schema("users").unwrap();

        pretty::assert_eq!(
            resolved,
            vec![ProjectName::Some(
                RelExpr::Select(
                    Box::new(RelExpr::RelVar(Relvar {
                        schema: users_schema,
                        alias: "users".into(),
                        delta: None,
                    })),
                    Expr::BinOp(
                        BinOp::Eq,
                        Box::new(Expr::Field(FieldProject {
                            table: "users".into(),
                            field: 0,
                            ty: AlgebraicType::identity(),
                        })),
                        Box::new(Expr::Param(Parameter::Sender, AlgebraicType::identity()))
                    )
                ),
                "users".into()
            )]
        );

        Ok(())
    }

    #[test]
    fn test_multiple_rls_rules_for_table() -> anyhow::Result<()> {
        let tx = SchemaViewer(module_def());
        let auth = AuthCtx::new(Identity::ZERO, Identity::ONE);
        let sql = "select * from player where level_num = 5";
        let resolved = resolve(sql, &tx, &auth)?;

        let users_schema = tx.schema("users").unwrap();
        let admins_schema = tx.schema("admins").unwrap();
        let player_schema = tx.schema("player").unwrap();

        pretty::assert_eq!(
            resolved,
            vec![
                ProjectName::Some(
                    RelExpr::Select(
                        Box::new(RelExpr::Select(
                            Box::new(RelExpr::Select(
                                Box::new(RelExpr::LeftDeepJoin(LeftDeepJoin {
                                    lhs: Box::new(RelExpr::RelVar(Relvar {
                                        schema: player_schema.clone(),
                                        alias: "player".into(),
                                        delta: None,
                                    })),
                                    rhs: Relvar {
                                        schema: users_schema.clone(),
                                        alias: RelvarName::Filter(1),
                                        delta: None,
                                    },
                                })),
                                Expr::BinOp(
                                    BinOp::Eq,
                                    Box::new(Expr::Field(FieldProject {
                                        table: RelvarName::Filter(1),
                                        field: 0,
                                        ty: AlgebraicType::identity(),
                                    })),
                                    Box::new(Expr::Param(Parameter::Sender, AlgebraicType::identity())),
                                ),
                            )),
                            Expr::BinOp(
                                BinOp::Eq,
                                Box::new(Expr::Field(FieldProject {
                                    table: "player".into(),
                                    field: 0,
                                    ty: AlgebraicType::U64,
                                })),
                                Box::new(Expr::Field(FieldProject {
                                    table: RelvarName::Filter(1),
                                    field: 1,
                                    ty: AlgebraicType::U64,
                                })),
                            ),
                        )),
                        Expr::BinOp(
                            BinOp::Eq,
                            Box::new(Expr::Field(FieldProject {
                                table: "player".into(),
                                field: 1,
                                ty: AlgebraicType::U64,
                            })),
                            Box::new(Expr::Value(AlgebraicValue::U64(5), AlgebraicType::U64)),
                        ),
                    ),
                    "player".into(),
                ),
                ProjectName::Some(
                    RelExpr::Select(
                        Box::new(RelExpr::Select(
                            Box::new(RelExpr::LeftDeepJoin(LeftDeepJoin {
                                lhs: Box::new(RelExpr::RelVar(Relvar {
                                    schema: player_schema.clone(),
                                    alias: "player".into(),
                                    delta: None,
                                })),
                                rhs: Relvar {
                                    schema: admins_schema.clone(),
                                    alias: RelvarName::Filter(2),
                                    delta: None,
                                },
                            })),
                            Expr::BinOp(
                                BinOp::Eq,
                                Box::new(Expr::Field(FieldProject {
                                    table: RelvarName::Filter(2),
                                    field: 0,
                                    ty: AlgebraicType::identity(),
                                })),
                                Box::new(Expr::Param(Parameter::Sender, AlgebraicType::identity())),
                            ),
                        )),
                        Expr::BinOp(
                            BinOp::Eq,
                            Box::new(Expr::Field(FieldProject {
                                table: "player".into(),
                                field: 1,
                                ty: AlgebraicType::U64,
                            })),
                            Box::new(Expr::Value(AlgebraicValue::U64(5), AlgebraicType::U64)),
                        ),
                    ),
                    "player".into(),
                ),
            ]
        );

        Ok(())
    }

    /// The name of each relvar in an expression, outermost join first
    fn relvar_names(expr: &ProjectName) -> Vec<RelvarName> {
        let (ProjectName::None(expr) | ProjectName::Some(expr, _)) = expr;
        let mut names = vec![];
        expr.visit(&mut |expr| match expr {
            RelExpr::RelVar(rhs)
            | RelExpr::LeftDeepJoin(LeftDeepJoin { rhs, .. })
            | RelExpr::EqJoin(LeftDeepJoin { rhs, .. }, ..) => names.push(rhs.alias.clone()),
            RelExpr::Select(..) => {}
        });
        names
    }

    /// Whatever a statement calls its tables, it is resolved to the same expression,
    /// in which only the names that the statement states differ.
    #[test]
    fn test_filter_tables_are_apart_from_stated_names() -> anyhow::Result<()> {
        let tx = SchemaViewer(module_def());
        let auth = AuthCtx::new(Identity::ZERO, Identity::ONE);

        for alias in ["u", "users", "admins", "#1", "Filter(1)", "1", "U", "é", " "] {
            let resolved = resolve(&format!("select * from player \"{alias}\""), &tx, &auth)?;
            let stated = RelvarName::Stated(RawIdentifier::new(alias));

            assert_eq!(resolved.len(), 2);
            for (i, expr) in resolved.iter().enumerate() {
                assert_eq!(expr.return_name(), Some(&stated));
                assert_eq!(expr.return_table_id(), Some(TableId(2)));
                assert_eq!(
                    relvar_names(expr),
                    vec![RelvarName::Filter(i as u32 + 1), stated.clone()]
                );
            }
        }

        Ok(())
    }

    /// Each table of each filter has a name of its own,
    /// also if a statement reads a table twice.
    #[test]
    fn test_filter_tables_are_apart_from_each_other() -> anyhow::Result<()> {
        let tx = SchemaViewer(module_def());
        let auth = AuthCtx::new(Identity::ZERO, Identity::ONE);
        let resolved = resolve(
            "select a.* from player a join player b on a.id = b.id join users u on b.id = u.id",
            &tx,
            &auth,
        )?;

        // Two filters for each `player`, and one for `users`
        assert_eq!(resolved.len(), 4);
        for expr in &resolved {
            let names = relvar_names(expr);
            assert_eq!(names.len(), 5);
            assert_eq!(names.iter().collect::<HashSet<_>>().len(), 5);
            for name in ["a", "b", "u"] {
                assert!(names.contains(&name.into()));
            }
        }

        Ok(())
    }

    /// A filter within a filter
    #[test]
    fn test_nested_filter_tables_are_apart() -> anyhow::Result<()> {
        /// `player` is filtered by `users`, which is filtered by `admins`.
        /// Both filters use the same alias, and the outer one an alias like that of a table.
        struct Nested(SchemaViewer);

        impl SchemaView for Nested {
            fn table_id(&self, name: &str) -> Option<TableId> {
                self.0.table_id(name)
            }

            fn schema_for_table(&self, table_id: TableId) -> Option<Arc<TableOrViewSchema>> {
                self.0.schema_for_table(table_id)
            }

            fn rls_rules_for_table(&self, table_id: TableId) -> anyhow::Result<Vec<Box<str>>> {
                Ok(match table_id {
                    TableId(0) => vec!["select a.* from users a join admins b on a.id = b.id".into()],
                    TableId(2) => vec!["select b.* from player b join users a on a.id = b.id".into()],
                    _ => vec![],
                })
            }
        }

        let tx = Nested(SchemaViewer(module_def()));
        let auth = AuthCtx::new(Identity::ZERO, Identity::ONE);

        for alias in ["a", "b", "b_1", "a_2", "b_1_2", "player"] {
            let resolved = resolve(&format!("select * from player {alias}"), &tx, &auth)?;
            assert_eq!(resolved.len(), 1);
            let names = relvar_names(&resolved[0]);
            assert_eq!(names.len(), 3);
            assert_eq!(names.iter().collect::<HashSet<_>>().len(), 3);
            assert_eq!(names.iter().filter(|name| name.is_stated(alias)).count(), 1);
            assert_eq!(resolved[0].return_table_id(), Some(TableId(2)));
        }

        Ok(())
    }
    /// Each `player` has two filters, so the number of expressions doubles with every join
    #[test]
    fn test_number_of_combined_filters() -> anyhow::Result<()> {
        let tx = SchemaViewer(module_def());
        let auth = AuthCtx::new(Identity::ZERO, Identity::ONE);
        let players = |n: usize| {
            let joins = (1..n).map(|i| format!(" join player p{i} on p0.id = p{i}.id"));
            format!("select p0.* from player p0{}", joins.collect::<String>())
        };

        assert_eq!(resolve(&players(3), &tx, &auth)?.len(), 8);
        assert_eq!(resolve(&players(10), &tx, &auth)?.len(), 1_024);
        assert!(resolve(&players(11), &tx, &auth).is_err());
        assert!(resolve(&players(100), &tx, &auth).is_err());

        // RLS does not apply to the owner
        let owner = AuthCtx::new(Identity::ONE, Identity::ONE);
        assert_eq!(resolve(&players(100), &tx, &owner)?.len(), 1);

        Ok(())
    }
}
