//! A saga: a trip books a flight, a hotel and a car, each a step, and when
//! one fails for good, the steps that succeeded are undone in reverse
//! order by compensating steps, on the test World in a temporary directory.
//!
//! ```sh
//! cargo run -p workflow-sdk-rs --example saga --features testing
//! ```

use workflow::worlds::testing::TestWorld;
use workflow::{FatalError, step, workflow};

#[step]
async fn book_flight(trip: String) -> Result<String, workflow::Error> {
    Ok(format!("flight for {trip}"))
}

#[step]
async fn book_hotel(trip: String) -> Result<String, workflow::Error> {
    Ok(format!("hotel for {trip}"))
}

/// Fails for good: no car is left, and retrying will not find one.
#[step]
async fn book_car(trip: String) -> Result<String, workflow::Error> {
    Err(FatalError::msg(format!("no car left for {trip}")).into())
}

#[step]
async fn cancel_booking(booking: String) -> String {
    format!("cancelled {booking}")
}

#[workflow]
async fn book_trip(trip: String) -> Result<Vec<String>, workflow::Error> {
    // The bookings made so far, undone last first if a later one fails.
    let mut booked = Vec::new();
    let booking = async {
        booked.push(book_flight(trip.clone()).await?);
        booked.push(book_hotel(trip.clone()).await?);
        booked.push(book_car(trip.clone()).await?);
        Ok::<_, workflow::Error>(())
    }
    .await;
    match booking {
        Ok(()) => Ok(booked),
        Err(error) => {
            let mut log = vec![format!("failed: {error}")];
            // The compensations are steps too, so a replay does not undo a
            // booking twice.
            for booking in booked.into_iter().rev() {
                log.push(cancel_booking(booking).await);
            }
            Ok(log)
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), workflow::Error> {
    let world = TestWorld::new();
    let run = book_trip.start_on(world.client(), "lisbon".into()).await?;
    for line in run.return_value().await? {
        println!("{line}");
    }
    world.close().await
}
