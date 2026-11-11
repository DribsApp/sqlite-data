#if canImport(CloudKit)
  import CloudKit
  import ConcurrencyExtrasTestSupport
  import Foundation
  import SQLiteData
  import Testing
  import TestLocals

  extension BaseCloudKitTests {
    @MainActor
    @Suite
    final class DefaultZoneDeletedEventTests: BaseCloudKitTests, @unchecked Sendable {
      nonisolated static let reportsCount = ZoneDeletionRecordingDelegate()
      nonisolated static let reportsZero = ZoneDeletionRecordingDelegate()
      nonisolated static let otherZone = ZoneDeletionRecordingDelegate()
      nonisolated static let encryptedReset = ZoneDeletionRecordingDelegate()
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test(.taskLocal($syncEngineDelegate, Self.reportsCount))
      func defaultZoneDeletionReportsDeletedRowCount() async throws {
                try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 1, title: "Personal")
            RemindersList(id: 2, title: "Business")
            RemindersList(id: 3, title: "Errands")
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        await syncEngine.handleEvent(
          SyncEngine.Event.fetchedDatabaseChanges(
            modifications: [],
            deletions: [(syncEngine.defaultZone.zoneID, .deleted)]
          ),
          syncEngine: syncEngine.private
        )

        try await syncEngine.processPendingDatabaseChanges(scope: .private)
        #expect(Self.reportsCount.counts == [3])
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test(.taskLocal($syncEngineDelegate, Self.reportsZero))
      func defaultZoneDeletionWithNoLocalRowsReportsZero() async throws {
        
        await syncEngine.handleEvent(
          SyncEngine.Event.fetchedDatabaseChanges(
            modifications: [],
            deletions: [(syncEngine.defaultZone.zoneID, .deleted)]
          ),
          syncEngine: syncEngine.private
        )

        try await syncEngine.processPendingDatabaseChanges(scope: .private)
        #expect(Self.reportsZero.counts == [0])
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test(.taskLocal($syncEngineDelegate, Self.otherZone))
      func otherZoneDeletionDoesNotReport() async throws {
                try await userDatabase.userWrite { db in
          try db.seed { RemindersList(id: 1, title: "Personal") }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        await syncEngine.handleEvent(
          SyncEngine.Event.fetchedDatabaseChanges(
            modifications: [],
            deletions: [
              (CKRecordZone.ID(zoneName: "external.zone", ownerName: "external.owner"), .deleted)
            ]
          ),
          syncEngine: syncEngine.private
        )

        #expect(Self.otherZone.counts == [])
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test(.taskLocal($syncEngineDelegate, Self.encryptedReset))
      func encryptedDataResetDoesNotReport() async throws {
                try await userDatabase.userWrite { db in
          try db.seed { RemindersList(id: 1, title: "Personal") }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        await syncEngine.handleEvent(
          SyncEngine.Event.fetchedDatabaseChanges(
            modifications: [],
            deletions: [(syncEngine.defaultZone.zoneID, .encryptedDataReset)]
          ),
          syncEngine: syncEngine.private
        )

        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        #expect(Self.encryptedReset.counts == [])
      }
    }
  }

  final class ZoneDeletionRecordingDelegate: SyncEngineDelegate {
    private let recorded = LockIsolated<[Int]>([])
    var counts: [Int] { recorded.value }
    func syncEngine(_ syncEngine: SyncEngine, defaultZoneDeletedRemotely deletedRowCount: Int) async {
      recorded.withValue { $0.append(deletedRowCount) }
    }
  }
#endif
