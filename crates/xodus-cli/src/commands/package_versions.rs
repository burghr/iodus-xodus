//! The versions of the current Store packages, for the update check of installed games.
//! The public catalog has no package version, and its dates also change without a new
//! package, so this asks the package service. It reads only, and downloads nothing.
use std::process::ExitCode;

use futures_util::StreamExt;
use serde_json::{Value, json};
use xodus::tokens::TokenManager;

use crate::{package, package_plan};

const PARALLEL: usize = 4;

/// The package that iOdus installs for a game: the first supported PC game package.
fn game_package(plan: &package_plan::Plan) -> Option<&package_plan::Choice> {
    plan.choices.iter().find(|c| c.supported && c.kind == "Game")
}

async fn check(client: &reqwest::Client, authorization: &str, product: &str, market: &str) -> Result<Value, String> {
    let plan = package_plan::resolve(client, product, market).await?;
    let choice = game_package(&plan).ok_or("This product has no supported PC game package")?;
    let details = package::get_package(client, authorization, &choice.content_id)
        .await
        .map_err(|error| error.to_string())?;
    if !details.content_id.eq_ignore_ascii_case(&choice.content_id) {
        return Err("Microsoft returned another package".into());
    }
    let version = xodus_service::store_updates::package_version(&details.version)
        .map_err(|_| "Microsoft returned an unknown package version")?;
    Ok(json!({"productId": product, "contentId": choice.content_id, "version": version}))
}

/// One product that fails does not hide the others: it is in `failed`, never in `packages`.
fn report(results: Vec<(String, Result<Value, String>)>) -> Value {
    let (mut packages, mut failed) = (Vec::new(), Vec::new());
    for (product, result) in results {
        match result {
            Ok(package) => packages.push(package),
            Err(error) => failed.push(json!({"productId": product, "error": error})),
        }
    }
    json!({"schema": 1, "packages": packages, "failed": failed})
}

pub async fn run(client: &reqwest::Client, tokens: &TokenManager, products: Vec<String>, market: String) -> ExitCode {
    let authorization = match package::authorization(client, tokens).await {
        Ok(value) => value,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::FAILURE;
        }
    };
    let market = market.to_uppercase();
    let (authorization, market) = (&authorization, &market);
    let results = futures_util::stream::iter(products)
        .map(|product| async move {
            let product = product.to_uppercase();
            let result = check(client, authorization, &product, market).await;
            (product, result)
        })
        .buffered(PARALLEL)
        .collect()
        .await;
    println!("{}", report(results));
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn package_versions_keep_failures_apart_from_versions() {
        let value = report(vec![
            ("9AAAAAAAAAAA".into(), Ok(json!({"productId": "9AAAAAAAAAAA", "contentId": "c", "version": "1.2.3.4"}))),
            ("9BBBBBBBBBBB".into(), Err("offline".into())),
        ]);
        assert_eq!(value["schema"], 1);
        assert_eq!(value["packages"].as_array().unwrap().len(), 1);
        assert_eq!(value["packages"][0]["version"], "1.2.3.4");
        assert_eq!(value["failed"], json!([{"productId": "9BBBBBBBBBBB", "error": "offline"}]));
    }
}
