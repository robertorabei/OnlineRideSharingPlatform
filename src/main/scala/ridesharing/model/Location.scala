package ridesharing.model

/** Represents 2D Cartesian coordinates */
final case class Location(x: Double, y: Double) {
    def distance(other: Location): Double=
        math.hypot(x - other.x, y - other.y)

    override def toString: String = f"($x%.2f, $y%.2f)" 
}