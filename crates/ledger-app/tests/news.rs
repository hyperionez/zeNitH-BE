use chrono::{DateTime, TimeZone, Utc};
use ledger_app::{latest_news, AppError, NewsArticle, NewsSource, MAX_NEWS_ARTICLES};

struct FakeSource {
    name: &'static str,
    result: Result<Vec<NewsArticle>, AppError>,
}

impl NewsSource for FakeSource {
    fn name(&self) -> &str {
        self.name
    }

    async fn articles(&self) -> Result<Vec<NewsArticle>, AppError> {
        match &self.result {
            Ok(articles) => Ok(articles.clone()),
            Err(_) => Err(AppError::NewsSource(format!(
                "{}: status HTTP 503",
                self.name
            ))),
        }
    }
}

fn hour(hour_of_day: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, 1, hour_of_day, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("nilai kosong"))
}

fn article(source: &str, link: &str, hour_of_day: u32) -> NewsArticle {
    NewsArticle {
        source: source.to_string(),
        title: format!("Judul {link}"),
        link: link.to_string(),
        published_at: hour(hour_of_day),
        summary: None,
    }
}

#[tokio::test]
async fn feeds_merge_newest_first_and_a_failed_feed_is_named_without_hiding_others() {
    let sources = [
        FakeSource {
            name: "Alpha",
            result: Ok(vec![
                article("Alpha", "https://alpha.test/a", 3),
                article("Alpha", "https://alpha.test/b", 1),
            ]),
        },
        FakeSource {
            name: "Beta",
            result: Err(AppError::NewsSource("gagal".to_string())),
        },
        FakeSource {
            name: "Gamma",
            result: Ok(vec![article("Gamma", "https://gamma.test/c", 2)]),
        },
    ];

    let digest = latest_news(&sources).await;

    let links: Vec<&str> = digest
        .articles
        .iter()
        .map(|item| item.link.as_str())
        .collect();
    assert_eq!(
        links,
        [
            "https://alpha.test/a",
            "https://gamma.test/c",
            "https://alpha.test/b"
        ]
    );
    assert_eq!(digest.failed_sources, ["Beta"]);
}

#[tokio::test]
async fn duplicate_and_non_https_links_are_dropped() {
    let sources = [
        FakeSource {
            name: "Alpha",
            result: Ok(vec![
                article("Alpha", "https://shared.test/story", 2),
                article("Alpha", "http://plain.test/story", 3),
                article("Alpha", "javascript:alert(1)", 4),
            ]),
        },
        FakeSource {
            name: "Beta",
            result: Ok(vec![article("Beta", "https://shared.test/story", 1)]),
        },
    ];

    let digest = latest_news(&sources).await;

    assert_eq!(
        digest.articles,
        vec![article("Alpha", "https://shared.test/story", 2)]
    );
}

#[tokio::test]
async fn the_digest_is_capped() {
    let articles = (0..MAX_NEWS_ARTICLES + 5)
        .map(|index| article("Alpha", &format!("https://alpha.test/{index}"), 1))
        .collect();
    let sources = [FakeSource {
        name: "Alpha",
        result: Ok(articles),
    }];

    let digest = latest_news(&sources).await;

    assert_eq!(digest.articles.len(), MAX_NEWS_ARTICLES);
}
