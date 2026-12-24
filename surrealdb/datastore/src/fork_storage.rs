use anyhow::{Result, bail};
use revision::revisioned;
use surrealdb_catalog::Error;
use surrealdb_kvs::impl_kv_value_revisioned;

use crate::catalog::{QUOTA_POLICY_FORMAT_REVISION, QUOTA_USAGE_FORMAT_REVISION};
use crate::version::MajorVersion;

/// Stable identifier written into datastores that require the native-quota fork.
pub const NATIVE_QUOTA_FORK_ID: &str = "mainlistactivity/surrealdb-native-quota";
/// Fork release written into new datastore markers as the minimum compatible release.
///
/// The public field name remains `minimum_compatible_fork_release` for the
/// frozen revision-1 marker encoding. The marker is written once at datastore
/// creation and never rewritten: it names the oldest fork release that may open
/// the datastore, and stays valid while every release in
/// [`COMPATIBLE_FORK_RELEASES`] reads the same protected format revisions.
pub const MINIMUM_COMPATIBLE_FORK_RELEASE: &str = "4.0.1-native-quota.1";
/// Release identity of this binary for storage compatibility comparisons.
pub const CURRENT_FORK_RELEASE: &str = "4.0.1-native-quota.6";
/// Fork releases sharing the same protected storage, catalog, and usage format
/// revisions. A datastore marker naming any of them may be opened by a binary of
/// any of them; a release outside the set is rejected. Membership is a
/// storage-format statement, not permission to mix versions in one datastore or
/// cluster: that policy stays exact-release-only.
pub const COMPATIBLE_FORK_RELEASES: &[&str] = &[
	"4.0.1-native-quota.1",
	"4.0.1-native-quota.2",
	"4.0.1-native-quota.3",
	"4.0.1-native-quota.4",
	"4.0.1-native-quota.5",
	"4.0.1-native-quota.6",
];
/// Current structured storage marker format.
pub const FORK_STORAGE_FORMAT_REVISION: u16 = 1;

/// Explicit migration lifecycle stored in the global fork marker.
#[revisioned(revision = 1)]
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ForkMigrationState {
	/// Every protected format is complete and normal startup may continue.
	Clean,
	/// An explicit offline migration started but has not completed.
	InProgress,
}

/// Structured compatibility marker paired with the fork-required storage version.
#[revisioned(revision = 1)]
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ForkStorageFormat {
	/// Marker payload format revision.
	pub format_revision: u16,
	/// Stable fork identity.
	pub fork_id: String,
	/// Upstream storage major on which the fork format is based.
	pub upstream_storage_major: u16,
	/// Native quota policy catalog format.
	pub quota_policy_format_revision: u16,
	/// Native quota usage catalog format.
	pub quota_usage_format_revision: u16,
	/// Exact fork release allowed to open this format (legacy field name retained).
	pub minimum_compatible_fork_release: String,
	/// Explicit migration state.
	pub migration_state: ForkMigrationState,
}

impl_kv_value_revisioned!(ForkStorageFormat);

impl ForkStorageFormat {
	/// Marker emitted by this binary for a new datastore.
	pub fn current() -> Self {
		Self {
			format_revision: FORK_STORAGE_FORMAT_REVISION,
			fork_id: NATIVE_QUOTA_FORK_ID.to_owned(),
			upstream_storage_major: MajorVersion::UPSTREAM_LATEST,
			quota_policy_format_revision: QUOTA_POLICY_FORMAT_REVISION,
			quota_usage_format_revision: QUOTA_USAGE_FORMAT_REVISION,
			minimum_compatible_fork_release: MINIMUM_COMPATIBLE_FORK_RELEASE.to_owned(),
			migration_state: ForkMigrationState::Clean,
		}
	}

	/// Fail closed on unknown identities, formats, or incomplete migration.
	pub fn validate(&self) -> Result<()> {
		if self.fork_id != NATIVE_QUOTA_FORK_ID {
			bail!(Error::ForkStorageFormatIncompatible {
				reason: format!("unknown datastore fork id '{}'", self.fork_id),
			});
		}
		if self.upstream_storage_major != MajorVersion::UPSTREAM_LATEST {
			bail!(Error::ForkStorageFormatIncompatible {
				reason: format!(
					"unsupported upstream storage major {}",
					self.upstream_storage_major
				),
			});
		}
		if !COMPATIBLE_FORK_RELEASES.contains(&self.minimum_compatible_fork_release.as_str()) {
			bail!(Error::ForkStorageFormatIncompatible {
				reason: format!(
					"datastore marker release {} is not in this binary's compatible release set",
					self.minimum_compatible_fork_release
				),
			});
		}
		if !COMPATIBLE_FORK_RELEASES.contains(&CURRENT_FORK_RELEASE) {
			bail!(Error::ForkStorageFormatIncompatible {
				reason: format!(
					"binary release {CURRENT_FORK_RELEASE} is not in its own compatible release set"
				),
			});
		}
		if self.format_revision > FORK_STORAGE_FORMAT_REVISION {
			bail!(Error::ForkStorageFormatIncompatible {
				reason: format!(
					"unsupported newer fork storage marker revision {}",
					self.format_revision
				),
			});
		}
		if self.quota_policy_format_revision > QUOTA_POLICY_FORMAT_REVISION {
			bail!(Error::ForkStorageFormatIncompatible {
				reason: format!(
					"unsupported newer quota policy format revision {}",
					self.quota_policy_format_revision
				),
			});
		}
		if self.quota_usage_format_revision > QUOTA_USAGE_FORMAT_REVISION {
			bail!(Error::ForkStorageFormatIncompatible {
				reason: format!(
					"unsupported newer quota usage format revision {}",
					self.quota_usage_format_revision
				),
			});
		}
		if self.format_revision < FORK_STORAGE_FORMAT_REVISION
			|| self.quota_policy_format_revision < QUOTA_POLICY_FORMAT_REVISION
			|| self.quota_usage_format_revision < QUOTA_USAGE_FORMAT_REVISION
			|| self.migration_state != ForkMigrationState::Clean
		{
			bail!(Error::ForkStorageMigrationRequired {
				actual: MajorVersion::LATEST,
			});
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use surrealdb_kvs::value::KVValue;

	use super::*;

	#[test]
	fn current_marker_revision_fixture_is_frozen() {
		assert_eq!(
			ForkStorageFormat::current().kv_encode_value().unwrap(),
			vec![
				1, 1, 39, 109, 97, 105, 110, 108, 105, 115, 116, 97, 99, 116, 105, 118, 105, 116,
				121, 47, 115, 117, 114, 114, 101, 97, 108, 100, 98, 45, 110, 97, 116, 105, 118,
				101, 45, 113, 117, 111, 116, 97, 4, 1, 1, 20, 52, 46, 48, 46, 49, 45, 110, 97, 116,
				105, 118, 101, 45, 113, 117, 111, 116, 97, 46, 49, 1, 0,
			]
		);
	}
	#[test]
	fn previous_fork_marker_requires_explicit_migration() {
		let mut marker = ForkStorageFormat::current();
		marker.upstream_storage_major = 3;
		marker.minimum_compatible_fork_release = "3.3.0-native-quota.1".to_owned();
		assert!(marker.validate().is_err());
	}

	#[test]
	fn marker_from_any_compatible_release_opens() {
		// A datastore written by an older binary in the compatible set (its
		// marker still names that release) opens when every protected format
		// revision matches exactly.
		for release in COMPATIBLE_FORK_RELEASES {
			let mut marker = ForkStorageFormat::current();
			marker.minimum_compatible_fork_release = release.to_string();
			assert!(marker.validate().is_ok(), "marker release {release} must open");
		}
	}

	#[test]
	fn marker_release_outside_the_compatible_set_is_rejected() {
		for release in ["3.3.0-native-quota.1", "4.0.1-native-quota.7", "4.0.1-native-quota.99"] {
			let mut marker = ForkStorageFormat::current();
			marker.minimum_compatible_fork_release = release.to_owned();
			assert!(marker.validate().is_err(), "marker release {release} must not open");
		}
	}

	#[test]
	fn format_revision_mismatch_rejects_even_inside_the_compatible_set() {
		let mut marker = ForkStorageFormat::current();
		marker.minimum_compatible_fork_release = CURRENT_FORK_RELEASE.to_owned();
		marker.quota_policy_format_revision += 1;
		assert!(marker.validate().is_err());
		let mut marker = ForkStorageFormat::current();
		marker.minimum_compatible_fork_release = CURRENT_FORK_RELEASE.to_owned();
		marker.format_revision += 1;
		assert!(marker.validate().is_err());
	}

	#[test]
	fn compatible_release_set_matches_the_compatibility_manifest() {
		let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
			.join("../../compatibility/native-quota-v1.json");
		let manifest: serde_json::Value =
			serde_json::from_str(&std::fs::read_to_string(root).unwrap()).unwrap();
		let listed: Vec<&str> = manifest["mixed_version"]["compatible_fork_releases"]
			.as_array()
			.unwrap()
			.iter()
			.map(|item| item.as_str().unwrap())
			.collect();
		assert_eq!(listed, COMPATIBLE_FORK_RELEASES);
		assert_eq!(manifest["fork_release"].as_str().unwrap(), CURRENT_FORK_RELEASE);
	}
}
