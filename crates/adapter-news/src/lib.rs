use std::time::Duration;

use adapter_prices::{HttpLimits, PoliteClient, PriceFetchError};
use chrono::{DateTime, Utc};
use ledger_app::{clip_untrusted, AppError, NewsArticle, NewsSource};
use quick_xml::events::Event;
use quick_xml::Reader;
use reqwest::header::HeaderMap;
use reqwest::Url;

pub const MAX_ARTICLES_PER_FEED: usize = 40;
pub const MAX_TITLE_CHARS: usize = 300;
pub const MAX_SUMMARY_CHARS: usize = 400;

pub const DEFAULT_FEEDS: [(&str, &str, &str); 4] = [
    (
        "CoinDesk",
        "https://www.coindesk.com",
        "/arc/outboundfeeds/rss",
    ),
    ("Cointelegraph", "https://cointelegraph.com", "/rss"),
    ("Decrypt", "https://decrypt.co", "/feed"),
    ("The Block", "https://www.theblock.co", "/rss.xml"),
];

pub const fn news_limits() -> HttpLimits {
    HttpLimits {
        timeout: Duration::from_secs(20),
        max_body_bytes: 4 * 1024 * 1024,
        min_request_interval: Duration::ZERO,
        default_cooldown: Duration::from_secs(15 * 60),
        max_cooldown: Duration::from_secs(3600),
    }
}

#[derive(Debug)]
pub struct RssFeed {
    name: String,
    path: String,
    client: PoliteClient,
}

impl RssFeed {
    pub fn new(name: &str, base_url: &str, path: &str) -> Result<Self, PriceFetchError> {
        Ok(Self {
            name: name.to_string(),
            path: path.to_string(),
            client: PoliteClient::new(base_url, news_limits())?,
        })
    }

    pub fn defaults() -> Result<Vec<Self>, PriceFetchError> {
        DEFAULT_FEEDS
            .iter()
            .map(|(name, base_url, path)| Self::new(name, base_url, path))
            .collect()
    }
}

impl NewsSource for RssFeed {
    fn name(&self) -> &str {
        &self.name
    }

    async fn articles(&self) -> Result<Vec<NewsArticle>, AppError> {
        let failure = |reason: String| AppError::NewsSource(format!("{}: {reason}", self.name));
        let fetched = self
            .client
            .get(self.client.url(&self.path, &[]), HeaderMap::new())
            .await
            .map_err(|error| failure(error.to_string()))?;
        if !fetched.status.is_success() {
            return Err(failure(format!("status HTTP {}", fetched.status.as_u16())));
        }
        parse_rss(&self.name, &fetched.body).map_err(failure)
    }
}

#[derive(Clone, Copy)]
enum Field {
    Title,
    Link,
    Published,
    Description,
}

#[derive(Default)]
struct RawItem {
    title: String,
    link: String,
    published: String,
    description: String,
}

impl RawItem {
    fn field_mut(&mut self, field: Field) -> &mut String {
        match field {
            Field::Title => &mut self.title,
            Field::Link => &mut self.link,
            Field::Published => &mut self.published,
            Field::Description => &mut self.description,
        }
    }

    fn into_article(self, source: &str) -> Option<NewsArticle> {
        let title = clip_chars(&plain_text(&self.title), MAX_TITLE_CHARS);
        let link = Url::parse(self.link.trim())
            .ok()
            .filter(|url| url.scheme() == "https" && url.host_str().is_some())?;
        let published_at = DateTime::parse_from_rfc2822(self.published.trim())
            .ok()?
            .with_timezone(&Utc);
        let summary = clip_chars(&plain_text(&self.description), MAX_SUMMARY_CHARS);
        (!title.is_empty()).then(|| NewsArticle {
            source: source.to_string(),
            title,
            link: link.to_string(),
            published_at,
            summary: (!summary.is_empty()).then_some(summary),
        })
    }
}

fn field_of(tag: &str) -> Option<Field> {
    match tag {
        "title" => Some(Field::Title),
        "link" => Some(Field::Link),
        "pubDate" => Some(Field::Published),
        "description" => Some(Field::Description),
        _ => None,
    }
}

pub fn parse_rss(source: &str, body: &[u8]) -> Result<Vec<NewsArticle>, String> {
    let mut reader = Reader::from_reader(body);
    let mut articles = Vec::new();
    let mut item: Option<RawItem> = None;
    let mut field: Option<Field> = None;
    loop {
        let event = reader
            .read_event()
            .map_err(|error| clip_untrusted(&error.to_string()).to_string())?;
        let text = match event {
            Event::Start(start) => {
                if start.name().as_ref() == "item" {
                    item = Some(RawItem::default());
                } else if item.is_some() {
                    field = field_of(start.name().as_ref());
                }
                continue;
            }
            Event::End(end) => {
                field = None;
                if end.name().as_ref() == "item" {
                    if let Some(article) = item.take().and_then(|raw| raw.into_article(source)) {
                        articles.push(article);
                    }
                    if articles.len() >= MAX_ARTICLES_PER_FEED {
                        break;
                    }
                }
                continue;
            }
            Event::Text(text) => text.xml10_content().into_owned(),
            Event::CData(data) => data.into_inner().into_owned(),
            Event::GeneralRef(reference) => match reference.resolve_char_ref() {
                Ok(Some(character)) => character.to_string(),
                _ => match reference.into_inner().as_ref() {
                    "lt" => "<".to_string(),
                    "gt" => ">".to_string(),
                    "amp" => "&".to_string(),
                    "quot" => "\"".to_string(),
                    "apos" => "'".to_string(),
                    name => format!("&{name};"),
                },
            },
            Event::Eof => break,
            _ => continue,
        };
        if let (Some(raw), Some(field)) = (item.as_mut(), field) {
            raw.field_mut(field).push_str(&text);
        }
    }
    Ok(articles)
}

fn plain_text(markup: &str) -> String {
    let mut text = String::with_capacity(markup.len());
    let mut in_tag = false;
    for character in markup.chars() {
        match character {
            '<' => in_tag = true,
            '>' if in_tag => {
                in_tag = false;
                text.push(' ');
            }
            _ if !in_tag => text.push(character),
            _ => {}
        }
    }
    decode_entities(&text)
        .split_whitespace()
        .map(|word| word.chars().filter(|c| !c.is_control()).collect::<String>())
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

fn decode_entities(text: &str) -> String {
    let mut decoded = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find('&') {
        decoded.push_str(&rest[..start]);
        let after_ampersand = &rest[start + 1..];
        let entity = after_ampersand
            .find(';')
            .filter(|end| *end <= 10)
            .and_then(|end| entity_char(&after_ampersand[..end]).map(|character| (character, end)));
        match entity {
            Some((character, end)) => {
                decoded.push(character);
                rest = &after_ampersand[end + 1..];
            }
            None => {
                decoded.push('&');
                rest = after_ampersand;
            }
        }
    }
    decoded.push_str(rest);
    decoded
}

fn entity_char(name: &str) -> Option<char> {
    let named = match name {
        "amp" => '&',
        "lt" => '<',
        "gt" => '>',
        "quot" => '"',
        "apos" => '\'',
        "nbsp" => ' ',
        "hellip" => '…',
        "mdash" => '—',
        "ndash" => '–',
        "lsquo" => '‘',
        "rsquo" => '’',
        "ldquo" => '“',
        "rdquo" => '”',
        _ => {
            let number = name.strip_prefix('#')?;
            let code = match number.strip_prefix(['x', 'X']) {
                Some(hex) => u32::from_str_radix(hex, 16).ok()?,
                None => number.parse().ok()?,
            };
            return char::from_u32(code);
        }
    };
    Some(named)
}

fn clip_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let mut clipped: String = text.chars().take(max_chars.saturating_sub(1)).collect();
    clipped.push('…');
    clipped
}
