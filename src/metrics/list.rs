//! Attribute a LIST only when the existing SDK or extension hook observes a send.
use crate::backend::ListReason;
use prometheus_client::{
    metrics::{counter::Counter, family::Family},
    registry::Registry,
};
use std::{cell::Cell, future::Future};

type Labels = [(&'static str, &'static str); 2];

fn repository(prefix: &str) -> &'static str {
    const REPOSITORIES: &[&str] = &[
        "almalinux",
        "alpine",
        "altlinux",
        "archlinux",
        "centos",
        "centos-stream",
        "cpan",
        "debian",
        "debian-security",
        "deepin",
        "fedora",
        "fedora-epel",
        "gentoo-distfiles",
        "gentoo-portage",
        "jenkins",
        "nodejs.org",
        "pypi",
        "rockylinux",
        "ubuntu",
        "ubuntu-ports",
    ];
    if prefix.is_empty() {
        return "root";
    }
    let mut parts = prefix.split('/');
    let mut name = parts.next().unwrap_or_default();
    if name.eq_ignore_ascii_case("mirrors") {
        name = parts.next().unwrap_or_default();
    }
    REPOSITORIES
        .iter()
        .copied()
        .find(|repo| name.eq_ignore_ascii_case(repo))
        .unwrap_or("other")
}

// Scoped to polling this page, not the thread or FUSE request. The SDK and
// extension retry loop can both run for one page (unsupported ext-v1 fallback).
struct Page {
    labels: Labels,
    sent: Cell<bool>,
}
tokio::task_local! { static PAGE: Page; }

pub(crate) async fn list_scope<T>(
    reason: ListReason,
    prefix: &str,
    continuation: bool,
    after: Option<&str>,
    request: impl Future<Output = T>,
) -> T {
    // The initial flat scan uses an empty wire prefix and the directory as
    // start-after. A delimiter cursor instead resumes within its own prefix.
    let (directory, reason) = match reason {
        ListReason::FlatSubtree => (after.unwrap_or(prefix), "flat_subtree"),
        _ if continuation || after.is_some() => (prefix, "pagination"),
        ListReason::LookupParentPreload => (prefix, "lookup_parent_preload"),
        ListReason::ImplicitDirectoryProbe => (prefix, "implicit_directory_probe"),
        ListReason::DelimiterPage => (prefix, "delimiter_page"),
        ListReason::AmbiguousPrefixProbe => (prefix, "ambiguous_prefix_probe"),
        ListReason::DirectoryEmpty => (prefix, "directory_empty"),
        ListReason::Rename => (prefix, "rename"),
        ListReason::Other => (prefix, "other"),
    };
    let page = Page {
        labels: [("repository", repository(directory)), ("reason", reason)],
        sent: Cell::new(false),
    };
    PAGE.scope(page, request).await
}

#[derive(Debug, Default)]
pub(super) struct ListMetrics {
    requests: Family<Labels, Counter>,
    attempts: Family<Labels, Counter>,
}

impl ListMetrics {
    pub(super) fn attempt(&self, retry: bool) {
        let (labels, first) = PAGE
            .try_with(|page| (page.labels, !page.sent.replace(true)))
            .unwrap_or(([("repository", "other"), ("reason", "other")], !retry));
        self.attempts.get_or_create(&labels).inc();
        if first {
            self.requests.get_or_create(&labels).inc();
        }
    }

    pub(super) fn register(&self, registry: &mut Registry) {
        registry.register(
            "geesefs_s3_list_requests",
            "Logical LIST pages reaching a first transport attempt; retries and protocol fallback share one page",
            self.requests.clone(),
        );
        registry.register(
            "geesefs_s3_list_attempts",
            "LIST transport attempts including retries and protocol fallback; excludes presigning",
            self.attempts.clone(),
        );
    }
}
