package ridesharing

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import ridesharing.actors.*
import ridesharing.model.Location
import scala.concurrent.duration.*

object RideSharingTests:
    def main(args: Array[String]): Unit =
        val testKit = ActorTestKit("RideSharingTestSystem")
        try
            testBlacklist(testKit)
            testPricing(testKit)
            testBankIdempotencyAndAutoBan(testKit)
            testDispatcherRejectedBlacklisted(testKit)
            testDispatcherTieBreaker(testKit)
            testDispatcherFallbackOnReject(testKit)
            testDispatcherRejectConcurrentRide(testKit)
            testRideLifecycle(testKit)
            println("\n[SUCCESS] All 8 tests passed!")
        finally
            testKit.shutdownTestKit()

    /** Tests CheckEligibility, Ban/UnbanPassenger methods */
    private def testBlacklist(testKit: ActorTestKit): Unit =
        val blacklist = testKit.spawn(PassengerBlacklist(Set("P_BAD")))
        val probe = testKit.createTestProbe[PassengerBlacklist.EligibilityResult]()

        blacklist ! PassengerBlacklist.Command.CheckEligibility("P_OK", probe.ref)
        assert(probe.receiveMessage() == PassengerBlacklist.EligibilityResult("P_OK", true))

        blacklist ! PassengerBlacklist.Command.CheckEligibility("P_BAD", probe.ref)
        assert(probe.receiveMessage() == PassengerBlacklist.EligibilityResult("P_BAD", false))

        blacklist ! PassengerBlacklist.Command.BanPassenger("P_OK")
        blacklist ! PassengerBlacklist.Command.CheckEligibility("P_OK", probe.ref)
        assert(probe.receiveMessage() == PassengerBlacklist.EligibilityResult("P_OK", false))

        blacklist ! PassengerBlacklist.Command.UnbanPassenger("P_BAD")
        blacklist ! PassengerBlacklist.Command.CheckEligibility("P_BAD", probe.ref)
        assert(probe.receiveMessage() == PassengerBlacklist.EligibilityResult("P_BAD", true))
        println("PASS: testBlacklist")

    /** Tests the CalculateFare function */
    private def testPricing(testKit: ActorTestKit): Unit =
        val pricing = testKit.spawn(PricingService(baseFare = 3.0, ratePerUnit = 1.5))
        val probe = testKit.createTestProbe[PricingService.FareCalculated]()

        pricing ! PricingService.Command.CalculateFare("RIDE-1", Location(0, 0), Location(3, 4), probe.ref)
        assert(probe.receiveMessage() == PricingService.FareCalculated("RIDE-1", 10.5))
        println("PASS: testPricing")

    /** Tests payment idempotency and passenger banning in case of unpaid ride handling */
    private def testBankIdempotencyAndAutoBan(testKit: ActorTestKit): Unit =
        val monitor = testKit.spawn(RideMonitor())
        val blacklist = testKit.spawn(PassengerBlacklist())
        val bank = testKit.spawn(Bank(monitor, blacklist, Map("P1" -> 50.0, "P_BROKE" -> 2.0, "D1" -> 0.0)))
        val passengerProbe = testKit.createTestProbe[Passenger.Command]()
        val dispatcherProbe = testKit.createTestProbe[Dispatcher.Command]()
        val balanceProbe = testKit.createTestProbe[Bank.BalanceResponse]()
        val eligProbe = testKit.createTestProbe[PassengerBlacklist.EligibilityResult]()

        // Send the exact same payment twice
        val payment = Bank.Command.ProcessPayment(
            "RIDE-1", "P1", "D1", 10.0, Location(5, 5), passengerProbe.ref, dispatcherProbe.ref
        )
        bank ! payment
        bank ! payment

        assert(passengerProbe.receiveMessage() == Passenger.Command.RideCompleted("RIDE-1", paymentSucceeded = true))
        passengerProbe.expectNoMessage(200.millis)

        bank ! Bank.Command.GetBalance("P1", balanceProbe.ref)
        assert(balanceProbe.receiveMessage() == Bank.BalanceResponse("P1", Some(40.0)))

        bank ! Bank.Command.GetBalance("D1", balanceProbe.ref)
        assert(balanceProbe.receiveMessage() == Bank.BalanceResponse("D1", Some(10.0)))

        // Insufficient funds -> balances unchanged + auto-ban
        bank ! Bank.Command.ProcessPayment(
            "RIDE-FAIL", "P_BROKE", "D1", 15.0, Location(5, 5), passengerProbe.ref, dispatcherProbe.ref
        )
        assert(passengerProbe.receiveMessage() == Passenger.Command.RideCompleted("RIDE-FAIL", paymentSucceeded = false))

        bank ! Bank.Command.GetBalance("P_BROKE", balanceProbe.ref)
        assert(balanceProbe.receiveMessage() == Bank.BalanceResponse("P_BROKE", Some(2.0)))

        blacklist ! PassengerBlacklist.Command.CheckEligibility("P_BROKE", eligProbe.ref)
        assert(eligProbe.receiveMessage() == PassengerBlacklist.EligibilityResult("P_BROKE", false))
        println("PASS: testBankIdempotencyAndAutoBan")

    /** Tests the dispatcher's capacity to handle banned passenger's ride request */
    private def testDispatcherRejectedBlacklisted(testKit: ActorTestKit): Unit =
        val monitor = testKit.spawn(RideMonitor())
        val blacklist = testKit.spawn(PassengerBlacklist(Set("P_BAN")))
        val pricing = testKit.spawn(PricingService())
        val bank = testKit.spawn(Bank(monitor, blacklist))
        val d1 = testKit.spawn(Driver("D1", Location(0, 0)))
        val dispatcher = testKit.spawn(Dispatcher(blacklist, List(("D1", Location(0, 0), d1)), pricing, bank))

        val passengerProbe = testKit.createTestProbe[Passenger.Command]()
        dispatcher ! Dispatcher.Command.RequestRide("P_BAN", Location(0, 0), Location(1, 1), passengerProbe.ref)
        assert(passengerProbe.receiveMessage() == Passenger.Command.RideRejected("Passenger is blacklisted"))
        println("PASS: testDispatcherRejectedBlacklisted")

    /** Tests Dispatcher's capacity of handling a tie-breaker between two equal distance drivers */
    private def testDispatcherTieBreaker(testKit: ActorTestKit): Unit =
        val monitor = testKit.spawn(RideMonitor())
        val blacklist = testKit.spawn(PassengerBlacklist())
        val pricing = testKit.spawn(PricingService())
        val bank = testKit.spawn(Bank(monitor, blacklist, Map("P1" -> 50.0, "D1" -> 0.0, "D2" -> 0.0)))

        // Both D1 and D2 are at distance 1.0 from (0, 0)
        val d2 = testKit.spawn(Driver("D2", Location(0, 1)))
        val d1 = testKit.spawn(Driver("D1", Location(1, 0)))
        val dispatcher = testKit.spawn(
            Dispatcher(blacklist, List(("D2", Location(0, 1), d2), ("D1", Location(1, 0), d1)), pricing, bank)
        )

        val passengerProbe = testKit.createTestProbe[Passenger.Command]()
        dispatcher ! Dispatcher.Command.RequestRide("P1", Location(0, 0), Location(0, 2), passengerProbe.ref)
        assert(passengerProbe.receiveMessage() == Passenger.Command.RideAccepted("RIDE-1", "D1"))
        println("PASS: testDispatcherTieBreaker")

    /** Tests Dispatcher's capacity to assign other driver after the closest one rejects it */
    private def testDispatcherFallbackOnReject(testKit: ActorTestKit): Unit =
        val monitor = testKit.spawn(RideMonitor())
        val blacklist = testKit.spawn(PassengerBlacklist())
        val pricing = testKit.spawn(PricingService())
        val bank = testKit.spawn(Bank(monitor, blacklist, Map("P1" -> 50.0, "D1" -> 0.0, "D2" -> 0.0)))

        // D1 rejects every ride, but is closer to passenger than D2
        val d1 = testKit.spawn(Driver("D1", Location(0, 0), (_, _) => false))
        val d2 = testKit.spawn(Driver("D2", Location(2, 0), (_, _) => true))
        val dispatcher = testKit.spawn(
            Dispatcher(blacklist, List(("D1", Location(0, 0), d1), ("D2", Location(2, 0), d2)), pricing, bank)
        )

        val passengerProbe = testKit.createTestProbe[Passenger.Command]()
        dispatcher ! Dispatcher.Command.RequestRide("P1", Location(0, 0), Location(0, 2), passengerProbe.ref)
        assert(passengerProbe.receiveMessage() == Passenger.Command.RideAccepted("RIDE-1", "D2"))
        println("PASS: testDispatcherFallbackOnReject")

    /** Tests Dispatcher's concurrency guard that prevents single passenger to book multiple rides simultaneously */
    private def testDispatcherRejectConcurrentRide(testKit: ActorTestKit): Unit =
        val monitor = testKit.spawn(RideMonitor())
        val blacklist = testKit.spawn(PassengerBlacklist())
        val pricing = testKit.spawn(PricingService())
        val bank = testKit.spawn(Bank(monitor, blacklist, Map("P1" -> 50.0, "D1" -> 0.0, "D2" -> 0.0)))

        val d1 = testKit.spawn(Driver("D1", Location(0, 0)))
        val d2 = testKit.spawn(Driver("D2", Location(1, 0)))
        val dispatcher = testKit.spawn(
            Dispatcher(blacklist, List(("D1", Location(0, 0), d1), ("D2", Location(1, 0), d2)), pricing, bank)
        )

        val passengerProbe = testKit.createTestProbe[Passenger.Command]()
        dispatcher ! Dispatcher.Command.RequestRide("P1", Location(0, 0), Location(0, 5), passengerProbe.ref)
        assert(passengerProbe.receiveMessage() == Passenger.Command.RideAccepted("RIDE-1", "D1"))

        dispatcher ! Dispatcher.Command.RequestRide("P1", Location(0, 0), Location(1, 1), passengerProbe.ref)
        assert(
            passengerProbe.receiveMessage() ==
                Passenger.Command.RideRejected("Passenger already has an active or pending ride")
        )
        println("PASS: testDispatcherRejectConcurrentRide")

    /** Tests full ride cycle across all actors, including post-ride resource release and driver relocation */
    private def testRideLifecycle(testKit: ActorTestKit): Unit =
        val monitor = testKit.spawn(RideMonitor())
        val blacklist = testKit.spawn(PassengerBlacklist())
        val pricing = testKit.spawn(PricingService(baseFare = 3.0, ratePerUnit = 1.0))
        val bank = testKit.spawn(Bank(monitor, blacklist, Map("P1" -> 50.0, "P2" -> 50.0, "D1" -> 0.0)))
        val d1 = testKit.spawn(Driver("D1", Location(0, 0)))
        val dispatcher = testKit.spawn(Dispatcher(blacklist, List(("D1", Location(0, 0), d1)), pricing, bank))

        val p1Probe = testKit.createTestProbe[Passenger.Command]()
        val p2Probe = testKit.createTestProbe[Passenger.Command]()
        val analyticsProbe = testKit.createTestProbe[RideMonitor.Analytics]()

        dispatcher ! Dispatcher.Command.RequestRide("P1", Location(0, 0), Location(0, 2), p1Probe.ref)
        assert(p1Probe.receiveMessage() == Passenger.Command.RideAccepted("RIDE-1", "D1"))
        assert(p1Probe.receiveMessage(2.seconds) == Passenger.Command.RideCompleted("RIDE-1", paymentSucceeded = true))

        monitor ! RideMonitor.Command.GetAnalytics(analyticsProbe.ref)
        assert(analyticsProbe.receiveMessage() == RideMonitor.Analytics(totalCompletedRides = 1, totalRevenue = 5.0))

        // Verify D1 is free again at (0, 2)
        dispatcher ! Dispatcher.Command.RequestRide("P2", Location(0, 2), Location(0, 3), p2Probe.ref)
        assert(p2Probe.receiveMessage() == Passenger.Command.RideAccepted("RIDE-2", "D1"))
        println("PASS: testEndToEndRideLifecycle")