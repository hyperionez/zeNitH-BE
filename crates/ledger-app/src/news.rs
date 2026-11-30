use std::collections::HashSet;
use std::future::Future;

use chrono::{DateTime, Utc};

use crate::AppError;

pub const MAX_NEWS_ARTICLES: usize = 60;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewsArticle {
    pub source: String,
    pub title: String,
    pub link: String,
    pub published_at: DateTime<Utc>,
    pub summary: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NewsDigest {
    pub articles: Vec<NewsArticle>,
    pub failed_sources: Vec<String>,
}

pub trait NewsSource: Send + Sync {
    fn name(&self) -> &str;

    fn articles(&self) -> impl Future<Output = Result<Vec<NewsArticle>, AppError>> + Send;
}

pub async fn latest_news(sources: &[impl NewsSource]) -> NewsDigest {
    let results =
        futures_util::future::join_all(sources.iter().map(|source| source.articles())).await;
    let mut digest = NewsDigest::default();
    for (source, result) in sources.iter().zip(results) {
        match result {
            Ok(articles) => digest.articles.extend(articles),
            Err(_) => digest.failed_sources.push(source.name().to_string()),
        }
    }
    let mut seen_links = HashSet::new();
    digest.articles.retain(|article| {
        article.link.starts_with("https://") && seen_links.insert(article.link.clone())
    });
    digest
        .articles
        .sort_by_key(|article| std::cmp::Reverse(article.published_at));
    digest.articles.truncate(MAX_NEWS_ARTICLES);
    digest
}
