use crate::errors::{Entity, SbroadError};
use crate::ir::aggregates::AggregateKind;
use crate::ir::node::expression::{ExprChildren, Expression, EXPECTED_CHILDREN_CNT};
use crate::ir::node::{Cast, IndexExpr, IndexKey, NodeId, ScalarFunction};
use crate::ir::node::{Node32, Node64};
use crate::ir::types::CastType;
use crate::ir::Plan;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use smol_str::{format_smolstr, SmolStr, ToSmolStr};
use sql_type_system::expr::Type as TypeSystemType;
use sql_type_system::type_system::TypeAnalyzer;

use super::expression::{FunctionFeature, VolatilityType};
use super::types::DerivedType;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Function {
    pub name: SmolStr,
    pub volatility: VolatilityType,
    pub func_type: DerivedType,
    /// True if this function is provided by tarantool,
    /// when referencing this func in local sql, we must
    /// not use quotes
    pub is_system: bool,
}

impl Function {
    #[must_use]
    pub fn new(
        name: SmolStr,
        volatility: VolatilityType,
        func_type: DerivedType,
        is_system: bool,
    ) -> Self {
        Self {
            name,
            volatility,
            func_type,
            is_system,
        }
    }

    #[must_use]
    pub fn new_stable(name: SmolStr, func_type: DerivedType, is_system: bool) -> Self {
        Self::new(name, VolatilityType::Stable, func_type, is_system)
    }

    #[must_use]
    pub fn new_volatile(name: SmolStr, func_type: DerivedType, is_system: bool) -> Self {
        Self::new(name, VolatilityType::Volatile, func_type, is_system)
    }

    #[must_use]
    pub fn is_stable(&self) -> bool {
        matches!(self.volatility, VolatilityType::Stable)
    }

    #[must_use]
    pub fn is_volatile(&self) -> bool {
        matches!(self.volatility, VolatilityType::Volatile)
    }
}

impl Plan {
    /// Adds a stable function to the plan.
    pub fn add_stable_function(
        &mut self,
        function: &Function,
        children: Vec<NodeId>,
        feature: Option<FunctionFeature>,
    ) -> Result<NodeId, SbroadError> {
        if !function.is_stable() {
            return Err(SbroadError::Invalid(
                Entity::SQLFunction,
                Some(format_smolstr!("function {} is not stable", function.name)),
            ));
        }
        let func_expr = ScalarFunction {
            name: function.name.to_smolstr(),
            children,
            feature,
            func_type: function.func_type,
            is_system: function.is_system,
            volatility_type: function.volatility,
            is_window: false,
        };
        let func_id = self.nodes.push(func_expr.into());
        Ok(func_id)
    }

    /// Adds a volatile function to the plan.
    ///
    /// # Errors
    /// - Function is not volatile.
    /// - Function is not found in the plan.
    pub fn add_volatile_function(
        &mut self,
        function: &Function,
        children: Vec<NodeId>,
        feature: Option<FunctionFeature>,
    ) -> Result<NodeId, SbroadError> {
        if !function.is_volatile() {
            return Err(SbroadError::Invalid(
                Entity::VolatileFunction,
                Some(format_smolstr!(
                    "function {} is not volatile",
                    function.name
                )),
            ));
        }

        let func_expr = ScalarFunction {
            name: function.name.to_smolstr(),
            children,
            feature,
            func_type: function.func_type,
            is_system: function.is_system,
            volatility_type: function.volatility,
            is_window: false,
        };
        let func_id = self.nodes.push(func_expr.into());
        Ok(func_id)
    }

    /// Add aggregate function to plan
    pub fn add_aggregate_function(
        &mut self,
        kind: AggregateKind,
        children: Vec<NodeId>,
        is_distinct: bool,
    ) -> Result<NodeId, SbroadError> {
        // Arity is settled by overload resolution, so the only argument left to check is
        // group_concat's optional delimiter: it must be a literal, and DISTINCT forbids it.
        if kind == AggregateKind::GRCONCAT {
            match children.get(1) {
                Some(_) if is_distinct => {
                    return Err(SbroadError::Invalid(
                                Entity::Query,
                                Some(format_smolstr!(
                                    "distinct GROUP_CONCAT aggregate function has only one argument. Got: {} arguments", children.len()
                                )),
                            ));
                }
                Some(child)
                    if !matches!(self.get_expression_node(*child)?, Expression::Constant(_)) =>
                {
                    return Err(SbroadError::Invalid(
                                Entity::Query,
                                Some(format_smolstr!(
                                    "GROUP_CONCAT aggregate function second argument must be a string literal.")),
                            ));
                }
                _ => {}
            }
        }
        let feature = if is_distinct {
            Some(FunctionFeature::Distinct)
        } else {
            None
        };
        let func_expr = ScalarFunction {
            name: kind.to_smolstr(),
            // Filled in from the overload the type system resolves for this call.
            func_type: DerivedType::unknown(),
            children,
            feature,
            is_system: true,
            volatility_type: super::expression::VolatilityType::Stable,
            is_window: false,
        };
        let id = self.nodes.push(func_expr.into());
        Ok(id)
    }

    /// Add builtin window function to plan
    pub fn add_builtin_window_function(
        &mut self,
        func_name: SmolStr,
        children: Vec<NodeId>,
    ) -> Result<NodeId, SbroadError> {
        let func_name = match AggregateKind::from_name(&func_name) {
            Some(kind) => kind.to_smolstr(),
            None => {
                if !matches!(func_name.as_str(), "row_number" | "last_value") {
                    return Err(SbroadError::Invalid(
                        Entity::Query,
                        Some(format_smolstr!(
                            "window function {func_name} does not exist"
                        )),
                    ));
                }
                func_name
            }
        };

        let builtin_func = ScalarFunction {
            name: func_name,
            children,
            feature: None,
            // Filled in from the overload the type system resolves for this call.
            func_type: DerivedType::unknown(),
            is_system: true,
            is_window: true,
            volatility_type: VolatilityType::Stable,
        };
        let id = self.nodes.push(builtin_func.into());
        Ok(id)
    }

    /// Lower checked calls after all type analysis and implicit casts are complete.
    pub fn desugar_json_extract_path(&mut self) {
        for node in self.nodes.iter64_mut() {
            let Node64::ScalarFunction(func) = node else {
                continue;
            };
            if func.name != "json_extract_path" {
                continue;
            }
            let mut indexes = std::mem::take(&mut func.children);
            let child = indexes.remove(0);
            *node = Node64::Index(IndexExpr {
                child,
                indexes: indexes.into_iter().map(IndexKey::Element).collect(),
                cast_to: func.func_type,
            });
        }
    }

    /// Add explicit casts for some Expressions in IR plan.
    /// Exact expressions:
    ///   - ScalarFunction, Trim, Like
    ///   - Concat
    ///
    /// We add these casts in order to avoid SQL errors on local execution stage.
    /// An argument that is already casted to the target type is left as is,
    /// so we don't produce redundant casts like `a::text::text`.
    /// Nodes imported from views are skipped: they got their casts when the
    /// view plan was built, and `type_analyzer` does not know them.
    pub fn explicit_cast_func_args(
        &mut self,
        type_analyzer: &TypeAnalyzer<NodeId>,
    ) -> Result<(), SbroadError> {
        let type_report = type_analyzer.get_report();

        /// The type an argument must be casted to.
        #[derive(Clone, Copy)]
        enum CastTarget {
            /// The same type for every argument, no matter what the argument's own type is.
            Fixed(CastType),
            /// The argument's own type, taken from the type system report.
            FromReport,
        }

        // A node to cast the arguments of, its arguments and the type to cast them to.
        type ArgsToCast = (
            NodeId,
            SmallVec<[NodeId; EXPECTED_CHILDREN_CNT]>,
            CastTarget,
        );

        let func_args = self
            .nodes
            .iter64_with_ids()
            .filter_map(|(id, node)| {
                if let Node64::ScalarFunction(scalar_fn) = node {
                    Some((
                        id,
                        scalar_fn.children.clone().into(),
                        CastTarget::FromReport,
                    ))
                } else {
                    None
                }
            })
            // TRIM and LIKE are not ScalarFunction nodes, but Tarantool resolves their overload
            // the same way, so the reported type is what their arguments must be casted to.
            .chain(self.nodes.iter32_with_ids().filter_map(|(id, node)| {
                let (children, cast_target) = match node {
                    Node32::Trim(trim) => (trim.expr_children(), CastTarget::FromReport),
                    Node32::Like(like) => (like.expr_children(), CastTarget::FromReport),
                    // PostgreSQL concats strings with values of other types and we want to do the
                    // same, but Tarantool concats only strings, so we cast `||` arguments to text.
                    Node32::Concat(concat) => {
                        (concat.expr_children(), CastTarget::Fixed(CastType::String))
                    }
                    _ => return None,
                };
                Some((id, children, cast_target))
            }))
            .filter(|(id, _, _)| !self.is_imported_node(*id))
            .collect::<Vec<ArgsToCast>>();

        for (node_id, args, cast_target) in func_args.into_iter() {
            let targets = args
                .iter()
                .map(
                    |arg_id| match (cast_target, self.get_expression_node(*arg_id)?) {
                        (_, Expression::CountAsterisk(_)) => Ok(None),
                        (CastTarget::Fixed(cast_type), _) => Ok(Some(cast_type)),
                        // `GROUP BY` aliases can still appear here as placeholders. Type analysis
                        // records the type for the aliased child expression, not for the alias node.
                        (CastTarget::FromReport, _) => {
                            let arg_id = self.get_child_under_alias(*arg_id)?;
                            let target = type_report.get_type(&arg_id);
                            // JSON_EXTRACT_PATH needs the document cast before subscripting.
                            if target == TypeSystemType::Json
                                && type_report.get_return_type(&arg_id) == TypeSystemType::Map
                            {
                                return Ok(Some(CastType::Json));
                            }
                            DerivedType::from(target)
                                .get()
                                .filter(|ty| ty.is_scalar())
                                .map_or(Ok(None), |ty| CastType::try_from(&ty).map(Some))
                        }
                    },
                )
                .collect::<Result<Vec<_>, SbroadError>>()?;
            self.cast_fn_args(node_id, &targets)?;
        }

        Ok(())
    }

    /// Wrap each argument of `node_id` in a cast to its `targets` entry, skipping `count(*)`
    /// and arguments already cast to that type.
    pub fn cast_fn_args(
        &mut self,
        node_id: NodeId,
        targets: &[Option<CastType>],
    ) -> Result<(), SbroadError> {
        for (idx, cast_type) in targets.iter().enumerate() {
            let Some(cast_type) = *cast_type else {
                continue;
            };
            let arg_id = *self
                .get_expression_node(node_id)?
                .expr_children()
                .get(idx)
                .ok_or_else(|| {
                    SbroadError::Invalid(
                        Entity::Expression,
                        Some(format_smolstr!("function has no argument {idx}")),
                    )
                })?;
            match self.get_expression_node(arg_id)? {
                Expression::CountAsterisk(_) => continue,
                Expression::Cast(Cast { to, .. }) if *to == cast_type => continue,
                _ => {}
            }

            let cast_id = self.add_cast(arg_id, cast_type)?;
            let mut func_node_mut = self.get_mut_expression_node(node_id)?;
            let child_mut = func_node_mut
                .expr_children_mut()
                .into_iter()
                .nth(idx)
                .expect("`idx` is in bounds of children array");

            *child_mut = cast_id;
        }

        Ok(())
    }
}

/// Holds naming metadata for SQL function.
/// Used mostly for correct mapping between identifiers across different subsystems.
#[derive(Default)]
pub struct FunctionNameMapping {
    /// Function name in SQL as exposed to the users (e.g., in queries).
    pub sql: &'static str,
    /// Rust function in the source code, exposed using `#[tarantool::proc]`.
    pub rust_procedure: &'static str,
    /// Used when calling it via Tarantool, composed as '.' + name in sources.
    ///
    /// # Background
    /// - Tarantool looks for `lib<name>` when using plain names (exported by Picodata).
    /// - With `.<name>`, Tarantool searches the current executable instead.
    /// - This is needed for `box.func['proc_name']:call()` and `box.execute("select proc_name()")`.
    ///
    /// Using `.proc_name` makes Tarantool look for `proc_name` in the current executable,
    /// while `proc_name` would make it search for `libproc_name.so` containing `proc_name`.
    pub tarantool_symbol: &'static str,
    /// Initially, we made these functions volatile, but they lack in usability.
    /// These parameters might serve as modifiers to change the volatility to
    /// stable, allowing to a wider usage.
    /// See <https://git.picodata.io/core/picodata/-/issues/2064> for more information.
    /// **NOTE**: uses Tarantool type names.
    pub parameter_list: &'static [&'static str],
    /// Whether the procedure takes any number of arguments of any type.
    /// Tarantool then does not check them against `parameter_list`
    /// (`takes_raw_args`).
    pub variadic: bool,
}

/// Stores all identifiers mappings for the functions.
pub const FUNCTION_NAME_MAPPINGS: &[FunctionNameMapping] = &[
    FunctionNameMapping {
        sql: "pico_config_file_path",
        rust_procedure: "proc_config_file",
        tarantool_symbol: ".proc_config_file",
        parameter_list: &["string"],
        variadic: false,
    },
    FunctionNameMapping {
        sql: "pico_instance_dir",
        rust_procedure: "proc_instance_dir",
        tarantool_symbol: ".proc_instance_dir",
        parameter_list: &["string"],
        variadic: false,
    },
    FunctionNameMapping {
        sql: "pico_instance_name",
        rust_procedure: "proc_instance_name",
        tarantool_symbol: ".proc_instance_name",
        parameter_list: &["string"],
        variadic: false,
    },
    FunctionNameMapping {
        sql: "pico_instance_uuid",
        rust_procedure: "proc_instance_uuid",
        tarantool_symbol: ".proc_instance_uuid",
        parameter_list: &[],
        variadic: false,
    },
    FunctionNameMapping {
        sql: "pico_raft_leader_id",
        rust_procedure: "proc_raft_leader_id",
        tarantool_symbol: ".proc_raft_leader_id",
        parameter_list: &[],
        variadic: false,
    },
    FunctionNameMapping {
        sql: "pico_raft_leader_uuid",
        rust_procedure: "proc_raft_leader_uuid",
        tarantool_symbol: ".proc_raft_leader_uuid",
        parameter_list: &[],
        variadic: false,
    },
    FunctionNameMapping {
        sql: "pico_replicaset_name",
        rust_procedure: "proc_replicaset_name",
        tarantool_symbol: ".proc_replicaset_name",
        parameter_list: &["string"],
        variadic: false,
    },
    FunctionNameMapping {
        sql: "pico_tier_name",
        rust_procedure: "proc_tier_name",
        tarantool_symbol: ".proc_tier_name",
        parameter_list: &["string"],
        variadic: false,
    },
    FunctionNameMapping {
        sql: "version",
        rust_procedure: "proc_picodata_version",
        tarantool_symbol: ".proc_picodata_version",
        parameter_list: &[],
        variadic: false,
    },
    FunctionNameMapping {
        sql: "pico_log_level",
        rust_procedure: "proc_log_level",
        tarantool_symbol: ".proc_log_level",
        parameter_list: &[],
        variadic: false,
    },
    FunctionNameMapping {
        sql: "pico_log_level_map",
        rust_procedure: "proc_log_level_map",
        tarantool_symbol: ".proc_log_level_map",
        parameter_list: &[],
        variadic: false,
    },
    FunctionNameMapping {
        sql: "pico_size_pretty",
        rust_procedure: "proc_size_pretty",
        tarantool_symbol: ".proc_size_pretty",
        parameter_list: &["number"],
        variadic: false,
    },
    FunctionNameMapping {
        sql: "pico_num_pretty",
        rust_procedure: "proc_num_pretty",
        tarantool_symbol: ".proc_num_pretty",
        parameter_list: &["number"],
        variadic: false,
    },
    FunctionNameMapping {
        sql: "pico_sql_pretty",
        rust_procedure: "proc_sql_pretty",
        tarantool_symbol: ".proc_sql_pretty",
        parameter_list: &["string"],
        variadic: false,
    },
    FunctionNameMapping {
        sql: "format",
        rust_procedure: "proc_format",
        tarantool_symbol: ".proc_format",
        parameter_list: &[],
        variadic: true,
    },
];

/// Maps normalized name to real procedure name in tarantool.
pub fn get_real_function_name(name: &str) -> Option<&'static str> {
    FUNCTION_NAME_MAPPINGS
        .iter()
        .find(|&mapping| mapping.sql == name)
        .map(|mapping| mapping.tarantool_symbol)
}
