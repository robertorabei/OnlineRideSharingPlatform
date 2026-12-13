package ridesharing.model

final case class CompletedRide(
    rideId: String,
    passengerId: String,
    driverId: String,
    fare: Double,
    paymentSucceeded: Boolean
)   