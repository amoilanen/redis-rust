/// E2E tests for geospatial commands: GEOADD.
///
/// Each test starts a fresh master server process, sends commands over TCP,
/// and asserts on the RESP responses.

mod common;

use anyhow::Result;
use common::{find_free_port, ServerProcess};

#[test]
fn test_geoadd_replies_with_locations_added() -> Result<()> {
    let port = find_free_port();
    let server = ServerProcess::start_master(port);
    let mut client = server.client();

    assert_eq!(client.send_command(&["GEOADD", "places", "11.5030378", "48.164271", "Munich"])?, "1");
    Ok(())
}

#[test]
fn test_geoadd_errors_keep_connection_usable() -> Result<()> {
    let port = find_free_port();
    let server = ServerProcess::start_master(port);
    let mut client = server.client();

    let err = client.send_command(&["GEOADD", "places", "1", "2"]).unwrap_err();
    assert_eq!(err.to_string(), "ERR wrong number of arguments for 'geoadd' command");

    assert_eq!(client.send_command(&["GEOADD", "places", "-0.0884948", "51.506479", "London"])?, "1");
    Ok(())
}
