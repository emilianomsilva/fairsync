use crate::error::{FairSyncError, Result};
use globset::{Glob, GlobSet, GlobSetBuilder};

/// Glob-based include/exclude filter rules (similar to FreeFileSync / rsync).
#[derive(Debug, Clone)]
pub struct FilterRules {
    exclude: GlobSet,
    include: Option<GlobSet>,
    pub ignore_hidden: bool,
}

impl Default for FilterRules {
    fn default() -> Self {
        Self::new(&["*.fairsync_tmp", "*.ffs_tmp"], &[], false)
            .expect("default glob patterns must compile")
    }
}

impl FilterRules {
    /// Builds compiled `GlobSet` matchers from exclude and optional include patterns.
    pub fn new(
        exclude_patterns: &[&str],
        include_patterns: &[&str],
        ignore_hidden: bool,
    ) -> Result<Self> {
        let mut ex_builder = GlobSetBuilder::new();
        for pat in exclude_patterns {
            let glob = Glob::new(pat).map_err(|e| {
                FairSyncError::InvalidConfig(format!("Invalid exclude glob '{pat}': {e}"))
            })?;
            ex_builder.add(glob);
        }
        let exclude = ex_builder.build().map_err(|e| {
            FairSyncError::InvalidConfig(format!("Failed to build exclude globset: {e}"))
        })?;

        let include = if include_patterns.is_empty() {
            None
        } else {
            let mut in_builder = GlobSetBuilder::new();
            for pat in include_patterns {
                let glob = Glob::new(pat).map_err(|e| {
                    FairSyncError::InvalidConfig(format!("Invalid include glob '{pat}': {e}"))
                })?;
                in_builder.add(glob);
            }
            Some(in_builder.build().map_err(|e| {
                FairSyncError::InvalidConfig(format!("Failed to build include globset: {e}"))
            })?)
        };

        Ok(Self {
            exclude,
            include,
            ignore_hidden,
        })
    }

    /// Returns `true` if `rel_path` (normalized with `/`) should be included.
    pub fn is_included(&self, rel_path: &str, is_dir: bool) -> bool {
        if self.ignore_hidden
            && rel_path
                .rsplit('/')
                .next()
                .is_some_and(|name| name.starts_with('.'))
        {
            return false;
        }

        if self.exclude.is_match(rel_path) {
            return false;
        }

        // Directories are traversed unless explicitly excluded so nested includes can match.
        if is_dir {
            return true;
        }

        match &self.include {
            Some(inc) => inc.is_match(rel_path),
            None => true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filter_excludes_and_includes() {
        let rules = FilterRules::new(&["*.tmp", "target/**"], &["*.rs", "*.md"], true).unwrap();
        assert!(rules.is_included("src/main.rs", false));
        assert!(!rules.is_included("src/main.txt", false));
        assert!(!rules.is_included("target/debug/app.rs", false));
        assert!(!rules.is_included(".git/config", false));
        assert!(rules.is_included("src", true));
    }
}
