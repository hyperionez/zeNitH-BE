use adapter_news::{parse_rss, RssFeed, MAX_ARTICLES_PER_FEED, MAX_SUMMARY_CHARS};
use chrono::{TimeZone, Utc};

fn item(title: &str, link: &str, published: &str, description: &str) -> String {
    format!(
        "<item><title>{title}</title><link>{link}</link><pubDate>{published}</pubDate>\
         <description>{description}</description></item>"
    )
}

fn feed(items: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <rss version=\"2.0\" xmlns:atom=\"http://www.w3.org/2005/Atom\"><channel>\
         <title>Channel title</title><link>https://feed.test</link>\
         <atom:link href=\"https://feed.test/rss\" rel=\"self\"/>{items}</channel></rss>"
    )
}

const DATE: &str = "Sun, 29 Nov 2026 23:10:47 +0000";

#[test]
fn items_become_plain_text_articles_and_channel_fields_are_ignored() {
    let body = feed(&format!(
        "{}{}",
        item(
            "Bitcoin &amp; ETH rally",
            "<![CDATA[https://news.test/a?utm_source=rss]]>",
            DATE,
            "<![CDATA[<p style=\"float:right\"><img src=\"https://img.test/x.jpg\"></p><p>Prices rose&nbsp;5% &#8212; analysts&#x2019; view.</p>]]>",
        ),
        item(
            "<![CDATA[Second <b>story</b>]]>",
            "https://news.test/b",
            "Sat, 28 Nov 2026 10:00:00 GMT",
            "&lt;p&gt;Escaped &amp;amp; markup&lt;/p&gt;",
        ),
    ));

    let articles = parse_rss("Feed", body.as_bytes()).unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(articles.len(), 2);
    assert_eq!(articles[0].source, "Feed");
    assert_eq!(articles[0].title, "Bitcoin & ETH rally");
    assert_eq!(articles[0].link, "https://news.test/a?utm_source=rss");
    assert_eq!(
        articles[0].published_at,
        Utc.with_ymd_and_hms(2026, 11, 29, 23, 10, 47)
            .single()
            .unwrap_or_else(|| panic!("tanggal"))
    );
    assert_eq!(
        articles[0].summary.as_deref(),
        Some("Prices rose 5% — analysts’ view.")
    );
    assert_eq!(articles[1].title, "Second story");
    assert_eq!(articles[1].summary.as_deref(), Some("Escaped & markup"));
}

#[test]
fn items_without_https_link_valid_date_or_title_are_skipped() {
    let body = feed(&format!(
        "{}{}{}{}{}",
        item("Plain http", "http://news.test/a", DATE, ""),
        item("Script", "javascript:alert(1)", DATE, ""),
        item("No date", "https://news.test/b", "kemarin", ""),
        item("", "https://news.test/c", DATE, ""),
        item("Kept", "https://news.test/d", DATE, ""),
    ));

    let articles = parse_rss("Feed", body.as_bytes()).unwrap_or_else(|error| panic!("{error}"));

    let titles: Vec<&str> = articles
        .iter()
        .map(|article| article.title.as_str())
        .collect();
    assert_eq!(titles, ["Kept"]);
    assert_eq!(articles[0].summary, None);
}

#[test]
fn long_summaries_are_clipped_and_items_are_capped() {
    let long = "kata ".repeat(MAX_SUMMARY_CHARS);
    let items: String = (0..MAX_ARTICLES_PER_FEED + 3)
        .map(|index| item("Judul", &format!("https://news.test/{index}"), DATE, &long))
        .collect();

    let articles =
        parse_rss("Feed", feed(&items).as_bytes()).unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(articles.len(), MAX_ARTICLES_PER_FEED);
    let summary = articles[0].summary.clone().unwrap_or_default();
    assert_eq!(summary.chars().count(), MAX_SUMMARY_CHARS);
    assert!(summary.ends_with('…'));
}

#[test]
fn malformed_xml_is_an_error() {
    let result = parse_rss(
        "Feed",
        b"<rss><channel><item><title>x</item></channel></rss>",
    );

    assert!(result.is_err(), "{result:?}");
}

#[test]
fn default_feeds_are_https_only_and_an_http_feed_is_rejected() {
    assert_eq!(
        RssFeed::defaults()
            .map(|feeds| feeds.len())
            .unwrap_or_default(),
        4
    );
    assert!(RssFeed::new("Plain", "http://news.test", "/rss").is_err());
}
