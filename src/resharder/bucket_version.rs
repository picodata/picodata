use crate::column_name;
use crate::replicaset::Replicaset;
use crate::storage::Replicasets;
use crate::storage::SystemTable;
use crate::traft::op::Dml;
use crate::Result;
use tarantool::space::UpdateOps;

pub fn make_actualization_dmls(replicaset: &Replicaset) -> Result<(u64, Vec<Dml>)> {
    let mut dmls = vec![];

    let dml = Replicasets::dml_update(
        &[&replicaset.name],
        UpdateOps::new()
            // Actualize replicaset's bucket distribution version
            .into_assign(
                column_name!(Replicaset, current_bucket_state_version),
                replicaset.target_bucket_state_version,
            )?,
    );
    dmls.push(dml);

    Ok((replicaset.target_bucket_state_version, dmls))
}

pub fn make_version_bump_dml(replicaset: &Replicaset) -> Result<(u64, Dml)> {
    let dml = Replicasets::dml_update(
        &[&replicaset.name],
        UpdateOps::new()
            // Update current version, to signify one of the actions being performed
            .into_assign(
                column_name!(Replicaset, current_bucket_state_version),
                replicaset.target_bucket_state_version,
            )?
            // Bump the target version, because there are still more actions to perform
            .into_assign(
                column_name!(Replicaset, target_bucket_state_version),
                replicaset.target_bucket_state_version + 1,
            )?,
    );

    Ok((replicaset.target_bucket_state_version + 1, dml))
}
