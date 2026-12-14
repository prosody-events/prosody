//! Utility functions for environment variable parsing and handling.
//!
//! This module provides functions to parse environment variables into various
//! types, including vectors and durations. It also includes functions for
//! handling fallback values and optional durations.
//!
//! Throughout, a variable set to a blank value counts as unset. A deployment
//! that writes `FOO=` has not configured `FOO`, so it takes the same path as
//! one that never mentions it. Every other value the operator supplies is
//! parsed, and a value that fails to parse is an error — never a silent
//! substitution of the default.

use humantime::format_duration;
use std::fmt::Display;
use std::str::FromStr;
use std::time::Duration;
use std::{env, fs};
use validator::ValidationError;

/// Retrieves and parses an environment variable into the specified type.
///
/// # Errors
///
/// Returns an error if:
/// - The environment variable is not set
/// - The value cannot be parsed into the specified type
pub fn from_env<T>(env_var: &str) -> Result<T, String>
where
    T: FromStr<Err: Display>,
{
    let value_str = get_env_value(env_var)?;
    parse_with_error(env_var, &value_str)
}

/// Retrieves and parses an optional environment variable.
///
/// If the environment variable is not set, this function returns `Ok(None)`.
/// If it is set to "none" (case-insensitive), it also returns `Ok(None)`.
/// Otherwise, it attempts to parse the value into type `T`.
pub fn from_option_env<T>(env_var: &str) -> Result<Option<T>, String>
where
    T: FromStr<Err: Display>,
{
    option_value(env_var)
        .map(|value| parse_with_error(env_var, &value))
        .transpose()
}

/// Retrieves and parses an optional value from an environment variable or
/// from a file.
///
/// The variable has priority. When it is unset or blank, the variable
/// `{env_var}_FILE` can name a file that holds the value. A setup step writes
/// this file when it finds the value after the process environment is fixed.
/// Prosody trims the value from either source. A blank value or `none`
/// (case-insensitive) gives `Ok(None)`.
///
/// # Errors
///
/// Returns an error if the value cannot be parsed, or if `{env_var}_FILE`
/// names a file that cannot be read.
pub fn from_option_env_or_file<T>(env_var: &str) -> Result<Option<T>, String>
where
    T: FromStr<Err: Display>,
{
    option_env_or_file(env_var, |name| env::var(name).ok())
}

/// Retrieves and parses an optional environment variable with a fallback
/// value. Returns `Some(fallback)` if the variable is unset, `None` if it is
/// set to "none" (case-insensitive), or the parsed value otherwise.
///
/// # Errors
///
/// Returns an error if the environment variable is set but cannot be parsed
/// into the specified type.
pub fn from_option_env_with_fallback<T>(env_var: &str, fallback: T) -> Result<Option<T>, String>
where
    T: FromStr<Err: Display>,
{
    let Some(value_str) = env_value(env_var) else {
        return Ok(Some(fallback));
    };

    // Return None if the value is "none" (case-insensitive)
    if value_str.trim().eq_ignore_ascii_case("none") {
        return Ok(None);
    }

    Ok(Some(parse_with_error(env_var, &value_str)?))
}

/// Retrieves and parses an environment variable with a fallback value.
///
/// # Errors
///
/// Returns an error if the environment variable is set but cannot be parsed
/// into the specified type.
pub fn from_env_with_fallback<T>(env_var: &str, fallback: T) -> Result<T, String>
where
    T: FromStr<Err: Display>,
{
    let Some(value_str) = env_value(env_var) else {
        return Ok(fallback);
    };

    parse_with_error(env_var, &value_str)
}

/// Retrieves and parses a comma-separated environment variable into a vector.
///
/// # Errors
///
/// Returns an error if:
/// - The environment variable is not set
/// - Any of the comma-separated values cannot be parsed into the specified type
pub fn from_vec_env<T>(env_var: &str) -> Result<Vec<T>, String>
where
    T: FromStr<Err: Display>,
{
    get_env_value(env_var)?
        .split(',')
        .map(|value_str| parse_with_error(env_var, value_str.trim()))
        .collect()
}

/// Retrieves and parses an optional comma-separated environment variable into a
/// vector.
///
/// If the environment variable is not set, this function returns `Ok(None)`.
/// Otherwise, it attempts to parse each comma-separated value into type `T`. If
/// any value fails to parse, an error is returned.
pub fn from_optional_vec_env<T>(env_var: &str) -> Result<Option<Vec<T>>, String>
where
    T: FromStr,
    <T as FromStr>::Err: Display,
{
    // Return Ok(None) if the environment variable is not set.
    let Some(value_str) = env_value(env_var) else {
        return Ok(None);
    };

    // Split on commas, trim each part, and parse each element.
    value_str
        .split(',')
        .map(|s| parse_with_error(env_var, s.trim()))
        .collect::<Result<Vec<T>, String>>()
        .map(Some)
}

/// Retrieves and parses a duration environment variable with a fallback value.
///
/// # Errors
///
/// Returns an error if the environment variable is set but cannot be parsed as
/// a valid duration.
pub fn from_duration_env_with_fallback(
    env_var: &str,
    fallback: Duration,
) -> Result<Duration, String> {
    let Some(value_str) = env_value(env_var) else {
        return Ok(fallback);
    };

    parse_duration_with_error(env_var, &value_str)
}

/// Retrieves and parses an optional duration environment variable.
///
/// If the environment variable is not set, this function returns `Ok(None)`.
/// If it is set to "none" (case-insensitive), it also returns `Ok(None)`.
/// Otherwise, it attempts to parse the value as a duration using humantime.
///
/// # Errors
///
/// Returns an error if the environment variable is set but cannot be parsed as
/// a valid duration (unless the value is "none", which returns `Ok(None)`).
pub fn from_option_duration_env(env_var: &str) -> Result<Option<Duration>, String> {
    option_value(env_var)
        .map(|value| parse_duration_with_error(env_var, &value))
        .transpose()
}

/// Retrieves and parses an optional duration environment variable with a
/// fallback value. Returns `Some(fallback)` if the variable is unset, `None`
/// if it is set to "none" (case-insensitive), or the parsed duration
/// otherwise.
///
/// # Errors
///
/// Returns an error if the environment variable is set but cannot be parsed as
/// a valid duration.
pub fn from_option_duration_env_with_fallback(
    env_var: &str,
    fallback: Duration,
) -> Result<Option<Duration>, String> {
    let Some(value_str) = env_value(env_var) else {
        return Ok(Some(fallback));
    };

    // Return None if the value is "none" (case-insensitive)
    if value_str.trim().eq_ignore_ascii_case("none") {
        return Ok(None);
    }

    parse_duration_with_error(env_var, &value_str).map(Some)
}

/// Whether `env_var` holds a value. A blank value counts as unset.
pub(crate) fn is_set(env_var: &str) -> bool {
    env_value(env_var).is_some()
}

/// Rejects a zero duration. Each use gives a message that names the
/// environment variable. A nonzero newtype would only move this check into
/// every setter and parser.
pub(crate) fn validate_non_zero(duration: &Duration) -> Result<(), ValidationError> {
    if duration.is_zero() {
        return Err(ValidationError::new("zero"));
    }
    Ok(())
}

/// Rejects a `value` of `env_var` below `min`. `reason` tells the operator
/// why the minimum exists.
pub(crate) fn validate_at_least(
    env_var: &str,
    value: Duration,
    min: Duration,
    reason: &str,
) -> Result<(), ValidationError> {
    if value >= min {
        return Ok(());
    }
    let (value, min) = (format_duration(value), format_duration(min));
    Err(ValidationError::new("too_small").with_message(
        format!("{env_var} is {value}, so Prosody cannot start. {reason}. Set {min} or more.")
            .into(),
    ))
}

/// Rejects a backoff whose longest wait is below its first wait. Each pair
/// holds an environment variable and its value.
pub(crate) fn validate_backoff(
    (base_var, base): (&str, Duration),
    (max_var, max): (&str, Duration),
) -> Result<(), ValidationError> {
    if max >= base {
        return Ok(());
    }
    let (base, max) = (format_duration(base), format_duration(max));
    Err(ValidationError::new("max_below_base").with_message(
        format!(
            "{max_var} is {max}, below {base_var} ({base}), so Prosody cannot start. The longest \
             wait cannot be shorter than the first wait. Set {max_var} to {base} or more, or \
             lower {base_var}."
        )
        .into(),
    ))
}

/// Parses a string value into the specified type, providing a formatted error
/// message.
fn parse_with_error<T>(env_var: &str, value_str: &str) -> Result<T, String>
where
    T: FromStr<Err: Display>,
{
    value_str
        .parse()
        .map_err(|error| format!("failed to parse environment variable '${env_var}': {error:#}"))
}

/// The variable's value, or `None` when it is unset **or blank**.
///
/// A declared-but-empty variable — `FOO=` in a shell, or an env entry with an
/// empty value in a Kubernetes manifest — is how a deployment spells "not
/// configured". It takes the same path as an unset variable, so the caller
/// applies its default. The alternative is to hand `""` to the parser, which
/// rejects a value the operator never set.
fn env_value(env_var: &str) -> Option<String> {
    env::var(env_var)
        .ok()
        .filter(|value| !value.trim().is_empty())
}

/// Implements [`from_option_env_or_file`] with `lookup` as the source of
/// variables.
fn option_env_or_file<T>(
    env_var: &str,
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<Option<T>, String>
where
    T: FromStr<Err: Display>,
{
    let value = |name: &str| lookup(name).filter(|value| !value.trim().is_empty());
    if let Some(value) = value(env_var) {
        return parse_option(env_var, &value);
    }

    let file_var = format!("{env_var}_FILE");
    let Some(path) = value(&file_var) else {
        return Ok(None);
    };
    let content = fs::read_to_string(&path).map_err(|error| {
        format!("failed to read file '{path}' from environment variable '${file_var}': {error:#}")
    })?;
    parse_option(&file_var, &content)
}

/// The variable's value, or `None` when it is unset, blank, or `none`
/// (case-insensitive).
fn option_value(env_var: &str) -> Option<String> {
    env_value(env_var).filter(|value| !value.trim().eq_ignore_ascii_case("none"))
}

/// Parses the trimmed `value` of `var`. A blank value or `none`
/// (case-insensitive) gives `Ok(None)`.
fn parse_option<T>(var: &str, value: &str) -> Result<Option<T>, String>
where
    T: FromStr<Err: Display>,
{
    let value = value.trim();
    if value.is_empty() || value.eq_ignore_ascii_case("none") {
        return Ok(None);
    }
    parse_with_error(var, value).map(Some)
}

/// Retrieves the value of an environment variable that has no fallback.
fn get_env_value(env_var: &str) -> Result<String, String> {
    env_value(env_var).ok_or_else(|| {
        format!("value required and fallback environment variable '${env_var}' is not set")
    })
}

/// Parses a string value into a `Duration`, providing a formatted error
/// message.
fn parse_duration_with_error(env_var: &str, value_str: &str) -> Result<Duration, String> {
    match humantime::Duration::from_str(value_str) {
        Ok(duration) => Ok(duration.into()),
        Err(error) => Err(format!(
            "failed to parse environment variable '${env_var}': {error:#}"
        )),
    }
}

#[cfg(test)]
mod tests;
