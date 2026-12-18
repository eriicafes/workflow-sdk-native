//! A client build keeps each workflow's name and signature and leaves its
//! code out. Run with `--features client`.

#![cfg(feature = "client")]

use workflow::{Workflow, workflow};

#[workflow]
async fn greet(name: String, times: u32) -> String {
    unreachable!("a client build leaves workflow code out: {name} {times}")
}

#[test]
fn client_builds_keep_names_and_leave_code_out() {
    assert_eq!(greet::NAME, "workflow//client_build//greet");
    assert!(greet.entry().is_none());
    let args: <greet as Workflow>::Args = ("ada".to_owned(), 2);
    assert_eq!(greet::encode_args(&args).unwrap(), r#"[[1,2],"ada",2]"#);
}

#[test]
#[should_panic(expected = "client")]
fn client_builds_run_no_workers() {
    workflow::Worker::new(workflow::testing::TestWorld::new());
}
