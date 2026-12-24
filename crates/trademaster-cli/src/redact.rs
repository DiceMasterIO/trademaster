//! Keeps database passwords out of everything the CLI writes to stderr.

use std::io::{self, Write};
use std::sync::Arc;

const MASK: &str = "***";
/// Shorter secrets would mask ordinary words; the URL patterns still cover them.
const MIN_SECRET_LEN: usize = 3;

/// Removes known secrets and URL credentials from text.
#[derive(Debug, Clone, Default)]
pub(crate) struct Redactor {
    secrets: Arc<Vec<String>>,
}

impl Redactor {
    /// Collects the passwords of every connection string on the command line or in the
    /// environment, so they are masked even when an error echoes only a part of the input.
    pub(crate) fn from_process() -> Self {
        let mut redactor = Self::default();
        for arg in std::env::args_os() {
            redactor.add_url(&arg.to_string_lossy());
        }
        if let Ok(url) = std::env::var("DATABASE_URL") {
            redactor.add_url(&url);
        }
        if let Ok(password) = std::env::var("PGPASSWORD") {
            redactor.add_secret(&password);
        }
        redactor
    }

    pub(crate) fn add_url(&mut self, url: &str) {
        if let Some((_, rest)) = url.split_once("://")
            && let Some((userinfo, _)) = rest.rsplit_once('@')
            && let Some((_, password)) = userinfo.split_once(':')
        {
            self.add_secret(password);
        }
        // Every value, not just the ones named like a password: names are matched in several
        // spellings, and the driver logs the value of any parameter it does not know.
        if let Some((_, query)) = url.split_once('?') {
            for pair in query.split('&') {
                if let Some((_, value)) = pair.split_once('=') {
                    self.add_secret(value);
                    // The driver reads `+` in a query as a space, and `#` ends the query.
                    self.add_secret(&value.replace('+', " "));
                    if let Some((before, _)) = value.split_once('#') {
                        self.add_secret(before);
                        self.add_secret(&before.replace('+', " "));
                    }
                }
            }
        }
    }

    fn add_secret(&mut self, secret: &str) {
        let secrets = Arc::make_mut(&mut self.secrets);
        let decoded = percent_decode(secret);
        // JSON logs escape quotes and backslashes, which would hide a secret holding them.
        let escaped = serde_json::Value::from(decoded.as_str()).to_string();
        let escaped = escaped[1..escaped.len() - 1].to_string();
        for form in [secret.to_string(), decoded, escaped] {
            if form.len() >= MIN_SECRET_LEN && !secrets.contains(&form) {
                secrets.push(form);
            }
        }
    }

    /// Returns `text` with secrets and `scheme://user:password@` credentials masked.
    pub(crate) fn redact(&self, text: &str) -> String {
        let mut out = mask_url_credentials(text);
        for secret in self.secrets.iter() {
            out = out.replace(secret.as_str(), MASK);
        }
        out
    }
}

/// Rejects a URL whose user info holds characters that end the authority early. Parsing it
/// would move parts of the password into the host, database name, or an option, where error
/// messages repeat them.
pub(crate) fn check_database_url(url: &str) -> Result<(), &'static str> {
    let ambiguous = url
        .split_once("://")
        .and_then(|(_, rest)| rest.rsplit_once('@'))
        .is_some_and(|(userinfo, _)| userinfo.contains(['/', '?', '#']));
    if ambiguous {
        return Err(
            "invalid database URL: percent-encode `/`, `?`, `#` and `@` in the user name, \
             password and parameters (`%2F`, `%3F`, `%23`, `%40`)",
        );
    }
    Ok(())
}

fn mask_url_credentials(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("://") {
        let (head, tail) = rest.split_at(start + 3);
        out.push_str(head);
        let end = tail
            .find(|c: char| c.is_whitespace() || matches!(c, '\'' | '"' | '`'))
            .unwrap_or(tail.len());
        let (url, after) = tail.split_at(end);
        let (address, query) = match url.split_once('?') {
            // A `?` before the last `@` belongs to the password.
            Some((address, query)) if !query.contains('@') => (address, Some(query)),
            _ => (url, None),
        };
        match address.rsplit_once('@') {
            Some((userinfo, host)) if userinfo.contains(':') => {
                let user = userinfo.split(':').next().unwrap_or_default();
                out.extend([user, ":", MASK, "@", host]);
            }
            _ => out.push_str(address),
        }
        if let Some(query) = query {
            for (index, pair) in query.split('&').enumerate() {
                out.push(if index == 0 { '?' } else { '&' });
                match pair.split_once('=') {
                    Some((name, _)) => out.extend([name, "=", MASK]),
                    None => out.push_str(pair),
                }
            }
        }
        rest = after;
    }
    out.push_str(rest);
    out
}

fn percent_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let decoded = (bytes[i] == b'%')
            .then(|| raw.get(i + 1..i + 3))
            .flatten()
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        match decoded {
            Some(byte) => {
                out.push(byte);
                i += 3;
            }
            None => {
                out.push(bytes[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Log writer that masks each formatted event before it reaches stderr.
pub(crate) struct RedactingStderr(pub(crate) Redactor);

impl Write for RedactingStderr {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let line = self.0.redact(&String::from_utf8_lossy(buf));
        io::stderr().write_all(line.as_bytes())?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        io::stderr().flush()
    }
}

#[cfg(test)]
mod tests {
    use super::{Redactor, check_database_url};

    #[test]
    fn masks_known_secrets_in_every_form() {
        let mut redactor = Redactor::default();
        redactor.add_url("postgres://u:p%40ssw0rd@h/db");
        assert_eq!(
            redactor.redact("p%40ssw0rd and p@ssw0rd"),
            "*** and ***".to_string()
        );
    }

    #[test]
    fn masks_secrets_that_json_logs_escape() {
        let mut redactor = Redactor::default();
        redactor.add_url("postgres://u:a%22b%5Cc@h/db");
        assert_eq!(
            redactor.redact(r#"{"error":"a\"b\\c"}"#),
            r#"{"error":"***"}"#
        );
    }

    #[test]
    fn masks_credentials_of_urls_it_was_never_told_about() {
        assert_eq!(
            Redactor::default().redact("bad `postgres://u:pw@h/db` here"),
            "bad `postgres://u:***@h/db` here"
        );
    }

    #[test]
    fn masks_every_query_value_however_its_name_is_written() {
        for name in ["password", "PASSWORD", "pass%57ord", "sslpassword", "other"] {
            let mut redactor = Redactor::default();
            redactor.add_url(&format!("postgres://h/db?sslmode=x&{name}=ab%2Bcd+ef"));
            assert_eq!(
                redactor.redact("ab%2Bcd+ef | ab+cd+ef | ab+cd ef"),
                "*** | *** | ***",
                "{name}"
            );
        }
        assert_eq!(
            Redactor::default().redact("at `postgres://h/db?PassWord=abc&x=def` end"),
            "at `postgres://h/db?PassWord=***&x=***` end"
        );
    }

    #[test]
    fn accepts_encoded_passwords_only() {
        assert!(check_database_url("postgres://u:a%23b@h:5432/db").is_ok());
        assert!(check_database_url("postgres://u:a#b@h:5432/db").is_err());
    }
}
