use arcstr::ArcStr;
use bytes::Bytes;
use compact_str::CompactString;
use lazy_regex::regex;
use reqwest::header;
use reqwest::RequestBuilder;
use reqwest::Response;
use reqwest::StatusCode;
use serde::Deserialize;

const MANIFEST_TYPES: [(&str, &str); 5] = [
	("application/vnd.docker.distribution.manifest.v2+json", "0.5"),
	("application/vnd.docker.distribution.manifest.v1+prettyjws", "0.4"),
	("application/vnd.docker.distribution.manifest.list.v2+json", "0.5"),
	("application/vnd.oci.image.index.v1+json", "0.3"),
	("application/vnd.oci.image.manifest.v1+json", "0.3")
];

const LEGACY_MANIFEST_TYPES: [&str; 2] = ["application/vnd.docker.distribution.manifest.v1+json", "application/json"];

#[derive(Debug, thiserror::Error)]
pub enum Error {
	#[error("http transport error: {0}")]
	Http(#[from] reqwest::Error),
	#[error("unexpected HTTP status {0}")]
	Status(StatusCode),
	#[error("unsupported authentication challenge")]
	Challenge,
	#[error("upstream requires credentials, but none are configured")]
	MissingCredentials,
	#[error("refusing to send credentials to a token server without TLS")]
	InsecureRealm,
	#[error("upstream returned no usable token")]
	MissingToken,
	#[error("unsupported manifest media type {0:?}")]
	MediaType(Option<String>),
	#[error("invalid namespace {0:?}")]
	Namespace(String)
}

#[derive(Clone, Debug, Default)]
pub struct Options {
	pub host: CompactString,
	pub tls: bool,
	pub accept_invalid_certs: bool,
	pub user_agent: Option<ArcStr>,
	pub username: Option<CompactString>,
	pub password: Option<CompactString>
}

#[derive(Clone)]
enum Authorization {
	Basic,
	Bearer(ArcStr)
}

#[derive(Clone)]
pub struct Client {
	base_url: ArcStr,
	accept: ArcStr,
	user_agent: Option<ArcStr>,
	credentials: Option<(CompactString, CompactString)>,
	authorization: Option<Authorization>,
	http: reqwest::Client
}

#[derive(Debug, PartialEq, Eq)]
enum Challenge {
	Basic,
	Bearer { realm: String, service: Option<String> }
}

#[derive(Deserialize)]
struct Token {
	token: Option<ArcStr>,
	access_token: Option<ArcStr>
}

pub struct Manifest {
	pub body: Bytes,
	pub media_type: String,
	pub digest: Option<String>
}

fn parse_challenge(value: &str) -> Result<Challenge, Error> {
	let (scheme, parameters) = value.trim().split_once(' ').ok_or(Error::Challenge)?;
	let parameter = |name: &str| {
		regex!(r#"([A-Za-z_]+)\s*=\s*"([^"]*)""#)
			.captures_iter(parameters)
			.find(|capture| capture[1].eq_ignore_ascii_case(name))
			.map(|capture| capture[2].to_owned())
	};
	match scheme {
		s if s.eq_ignore_ascii_case("basic") => Ok(Challenge::Basic),
		s if s.eq_ignore_ascii_case("bearer") => Ok(Challenge::Bearer {
			realm: parameter("realm").ok_or(Error::Challenge)?,
			service: parameter("service")
		}),
		_ => Err(Error::Challenge)
	}
}

fn leaks_credentials(base_url: &str, realm: &str) -> bool {
	base_url.starts_with("https://") && !realm.to_ascii_lowercase().starts_with("https://")
}

fn is_manifest_type(media_type: &str) -> bool {
	MANIFEST_TYPES.iter().map(|(known, _)| *known).chain(LEGACY_MANIFEST_TYPES).any(|known| known == media_type)
}

fn accept_header(host: &str) -> String {
	let weighted = !(host == "gcr.io" || host.ends_with(".gcr.io"));
	MANIFEST_TYPES
		.iter()
		.map(|(media_type, quality)| match weighted {
			true => format!("{media_type}; q={quality}"),
			false => (*media_type).to_owned()
		})
		.collect::<Vec<_>>()
		.join(",")
}

impl Client {
	pub fn new(options: Options) -> Result<Self, Error> {
		let scheme = match options.tls {
			true => "https",
			false => "http"
		};
		let credentials = match (options.username, options.password) {
			(None, None) => None,
			(username, password) => Some((username.unwrap_or_default(), password.unwrap_or_default()))
		};
		Ok(Self {
			base_url: format!("{scheme}://{}", options.host).into(),
			accept: accept_header(&options.host).into(),
			user_agent: options.user_agent,
			credentials,
			authorization: None,
			http: reqwest::Client::builder().tls_danger_accept_invalid_certs(options.accept_invalid_certs).build()?
		})
	}

	fn request(&self, url: &str) -> RequestBuilder {
		let request = self.http.get(url);
		match &self.user_agent {
			Some(user_agent) => request.header(header::USER_AGENT, user_agent.as_str()),
			None => request
		}
	}

	fn authorized_request(&self, url: &str) -> RequestBuilder {
		let request = self.request(url);
		match (&self.authorization, &self.credentials) {
			(Some(Authorization::Bearer(token)), _) => request.bearer_auth(token),
			(Some(Authorization::Basic), Some((username, password))) => request.basic_auth(username, Some(password)),
			_ => request
		}
	}

	pub async fn authenticate(&mut self, scopes: &[&str]) -> Result<(), Error> {
		self.authorization = None;
		let response = self.request(&format!("{}/v2/", self.base_url)).send().await?;
		let Some(challenge) = response.headers().get(header::WWW_AUTHENTICATE) else {
			return Ok(());
		};
		self.authorization = match parse_challenge(challenge.to_str().map_err(|_| Error::Challenge)?)? {
			Challenge::Basic if self.credentials.is_some() => Some(Authorization::Basic),
			Challenge::Basic => return Err(Error::MissingCredentials),
			Challenge::Bearer { realm, service } => Some(Authorization::Bearer(self.token(&realm, service.as_deref(), scopes).await?))
		};
		Ok(())
	}

	async fn token(&self, realm: &str, service: Option<&str>, scopes: &[&str]) -> Result<ArcStr, Error> {
		let query = service.iter().map(|service| ("service", *service)).chain(scopes.iter().map(|scope| ("scope", *scope))).collect::<Vec<_>>();
		let mut request = self.request(realm).query(&query);
		if let Some((username, password)) = &self.credentials {
			if (leaks_credentials(&self.base_url, realm)) {
				return Err(Error::InsecureRealm);
			}
			request = request.basic_auth(username, Some(password));
		}
		let response = request.send().await?;
		if (response.status() != StatusCode::OK) {
			return Err(Error::Status(response.status()));
		}
		let token = response.json::<Token>().await?;
		token.token.or(token.access_token).filter(|token| !token.is_empty() && token != "unauthenticated").ok_or(Error::MissingToken)
	}

	async fn get(&self, path: &str, namespace: Option<&str>, accept: Option<&str>) -> Result<Response, Error> {
		let mut request = self.authorized_request(&format!("{}/v2/{path}", self.base_url));
		if let Some(namespace) = namespace {
			request = request.query(&[("ns", namespace)]);
		}
		if let Some(accept) = accept {
			request = request.header(header::ACCEPT, accept);
		}
		let response = request.send().await?;
		match response.status().is_success() {
			true => Ok(response),
			false => Err(Error::Status(response.status()))
		}
	}

	pub async fn manifest(&self, image: &str, reference: &str, namespace: Option<&str>) -> Result<Manifest, Error> {
		let response = self.get(&format!("{image}/manifests/{reference}"), namespace, Some(&self.accept)).await?;
		let header_value = |name: &str| response.headers().get(name).and_then(|value| value.to_str().ok()).map(str::to_owned);
		let media_type = header_value("content-type");
		let Some(media_type) = media_type.as_ref().filter(|media_type| is_manifest_type(media_type)) else {
			return Err(Error::MediaType(media_type));
		};
		let media_type = media_type.clone();
		let digest = header_value("docker-content-digest");
		Ok(Manifest { body: response.bytes().await?, media_type, digest })
	}

	pub async fn blob(&self, image: &str, digest: &str, namespace: Option<&str>) -> Result<Response, Error> {
		self.get(&format!("{image}/blobs/{digest}"), namespace, None).await
	}
}

#[cfg(test)]
mod tests {
	use actix_web::web;
	use actix_web::App;
	use actix_web::HttpRequest;
	use actix_web::HttpResponse;
	use actix_web::HttpServer;

	use super::*;

	const MANIFEST_TYPE: &str = "application/vnd.oci.image.manifest.v1+json";
	const BASIC: &str = "Basic dXNlcjpodW50ZXIy";

	fn header_of<'a>(request: &'a HttpRequest, name: &str) -> &'a str {
		request.headers().get(name).and_then(|value| value.to_str().ok()).unwrap_or_default()
	}

	async fn ping(request: HttpRequest) -> HttpResponse {
		let host = header_of(&request, "host");
		HttpResponse::Unauthorized().insert_header(("www-authenticate", format!(r#"Bearer realm="http://{host}/token",service="test""#))).finish()
	}

	async fn token(request: HttpRequest) -> HttpResponse {
		match (header_of(&request, "authorization"), request.query_string()) {
			(BASIC, "service=test&scope=repository%3Alibrary%2Fbusybox%3Apull") => HttpResponse::Ok().body(r#"{"access_token":"secret-token"}"#),
			_ => HttpResponse::Forbidden().finish()
		}
	}

	async fn manifest(request: HttpRequest) -> HttpResponse {
		match (header_of(&request, "authorization"), request.query_string()) {
			("Bearer secret-token", "ns=docker.io") => HttpResponse::Ok().content_type(MANIFEST_TYPE).insert_header(("docker-content-digest", "sha256:abc")).body("{}"),
			_ => HttpResponse::NotFound().finish()
		}
	}

	async fn html() -> HttpResponse {
		HttpResponse::Ok().content_type("text/html").body("<html></html>")
	}

	fn upstream() -> Client {
		let server = HttpServer::new(|| {
			App::new()
				.route("/v2/", web::get().to(ping))
				.route("/token", web::get().to(token))
				.route("/v2/library/busybox/manifests/latest", web::get().to(manifest))
				.route("/v2/library/busybox/manifests/html", web::get().to(html))
		})
		.workers(1)
		.bind("127.0.0.1:0")
		.unwrap();
		let host = server.addrs()[0].to_string();
		actix_web::rt::spawn(server.run());
		Client::new(Options { host: host.into(), username: Some("user".into()), password: Some("hunter2".into()), ..Options::default() }).unwrap()
	}

	#[actix_web::test]
	async fn fetches_a_manifest_with_a_bearer_token() {
		let mut client = upstream();
		client.authenticate(&["repository:library/busybox:pull"]).await.unwrap();

		let manifest = client.manifest("library/busybox", "latest", Some("docker.io")).await.unwrap();

		assert_eq!(manifest.body.as_ref(), b"{}");
		assert_eq!(manifest.media_type, MANIFEST_TYPE);
		assert_eq!(manifest.digest.as_deref(), Some("sha256:abc"));
	}

	#[actix_web::test]
	async fn reports_the_upstream_status() {
		let client = upstream();

		let result = client.manifest("library/busybox", "latest", None).await;

		assert!(matches!(result, Err(Error::Status(StatusCode::NOT_FOUND))));
	}

	#[actix_web::test]
	async fn refuses_unknown_manifest_types() {
		let client = upstream();

		let result = client.manifest("library/busybox", "html", None).await;

		assert!(matches!(result, Err(Error::MediaType(Some(media_type))) if media_type == "text/html"));
	}

	#[test]
	fn parses_challenges() {
		assert_eq!(parse_challenge(r#"BASIC Realm="Registry realm""#).unwrap(), Challenge::Basic);
		assert_eq!(parse_challenge(r#"bearer REALM="https://auth.example.com/token", Service="registry.example.com",scope="a:b:pull""#).unwrap(), Challenge::Bearer {
			realm: "https://auth.example.com/token".into(),
			service: Some("registry.example.com".into())
		});
		assert!(parse_challenge("Negotiate abc").is_err());
	}

	#[test]
	fn keeps_credentials_of_tls_upstreams_on_tls() {
		assert!(leaks_credentials("https://registry.example.com", "http://auth.example.com/token"));
		assert!(!leaks_credentials("https://registry.example.com", "HTTPS://auth.example.com/token"));
		assert!(!leaks_credentials("http://registry.local", "http://registry.local/token"));
	}

	#[test]
	fn accepts_legacy_manifest_types() {
		assert!(is_manifest_type("application/json"));
		assert!(is_manifest_type("application/vnd.docker.distribution.manifest.v1+json"));
		assert!(!is_manifest_type("text/html"));
	}

	#[test]
	fn omits_quality_values_for_gcr() {
		assert!(accept_header("registry-1.docker.io").contains("; q=0.5"));
		assert!(!accept_header("eu.gcr.io").contains("q="));
	}
}
