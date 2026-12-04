package ridesharing.model

enum RideStatus:
    case Requested
    case Active
    case Completed
    case Rejected

final case class Ride(
    rideId: String,
    passengerId: String,
    pickup: Location,
    dropoff: Location,
    fare: Double,
    driverId: Option[String] = None,
    status: RideStatus = RideStatus.Requested
):
    def distance: Double = pickup.distance(dropoff)

final case class CompletedRide(
    rideId: String,
    passengerId: String,
    driverId: String,
    fare: Double,
    paymentSucceeded: Boolean
)