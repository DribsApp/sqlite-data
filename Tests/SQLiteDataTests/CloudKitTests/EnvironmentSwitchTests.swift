#if canImport(CloudKit)
  import CloudKit
  import ConcurrencyExtras
  import CustomDump
  import SQLiteData
  import SQLiteDataTestSupport
  import Testing

  extension BaseCloudKitTests {
    /// The same device, the same iCloud account and the same local database, but the app now talks
    /// to a different CloudKit environment: an Xcode build (Development) replaced by a TestFlight
    /// build (Production) of the same app. The new environment is empty, yet the local metadata
    /// still says every record is already on the server.
    @MainActor
    final class EnvironmentSwitchTests: BaseCloudKitTests, @unchecked Sendable {
      /// Simulates the switch: the server forgets everything, the device is not told.
      private func switchToEmptyEnvironment() {
        container.privateCloudDatabase.state.withValue { $0.storage = [:] }
      }

      // * A list and a reminder are synced.
      // * The app switches to an empty CloudKit environment.
      // * The reminder is edited locally (the list is not).
      // => The edit must not cost the reminder: it stays on the device.
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test(.disabled("Reproduces the environment-switch deletion; see reuploadAllRecords()"))
      func editChildAfterSwitchingToEmptyEnvironment_keepsChild() async throws {
        try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 1, title: "Personal")
            Reminder(id: 1, title: "Get milk", remindersListID: 1)
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        switchToEmptyEnvironment()

        try await withDependencies {
          $0.currentTime.now += 1
        } operation: {
          try await userDatabase.userWrite { db in
            try Reminder.find(1).update { $0.title = "Get oat milk" }.execute(db)
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        try await syncEngine.processPendingDatabaseChanges(scope: .private)
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        try await userDatabase.read { db in
          try #expect(RemindersList.find(1).fetchCount(db) == 1)
          try #expect(Reminder.find(1).fetchOne(db)?.title == "Get oat milk")
        }
      }

      // * A list and a reminder are synced.
      // * The app switches to an empty CloudKit environment and calls 'reuploadAllRecords()'.
      // * The reminder is edited locally (the list is not).
      // => Both records reach the new server, the reminder under its list, and nothing is deleted.
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func reuploadAfterSwitch_thenEditChild_keepsChildAndUploadsBoth() async throws {
        try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 1, title: "Personal")
            Reminder(id: 1, title: "Get milk", remindersListID: 1)
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        switchToEmptyEnvironment()
        try await syncEngine.reuploadAllRecords()

        try await withDependencies {
          $0.currentTime.now += 1
        } operation: {
          try await userDatabase.userWrite { db in
            try Reminder.find(1).update { $0.title = "Get oat milk" }.execute(db)
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        try await syncEngine.processPendingDatabaseChanges(scope: .private)
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        try await userDatabase.read { db in
          try #expect(RemindersList.find(1).fetchCount(db) == 1)
          try #expect(Reminder.find(1).fetchOne(db)?.title == "Get oat milk")
        }
        let listRecord = try #require(serverRecord(RemindersList.recordID(for: 1)))
        let reminderRecord = try #require(serverRecord(Reminder.recordID(for: 1)))
        #expect(listRecord.encryptedValues["title"] as? String == "Personal")
        #expect(reminderRecord.encryptedValues["title"] as? String == "Get oat milk")
        #expect(reminderRecord.parent?.recordID == listRecord.recordID)
      }

      // * A list and a reminder are synced.
      // * The app switches to an empty CloudKit environment.
      // * 'reuploadAllRecords()' runs while the sync engine is stopped.
      // => Once the engine starts, both records are sent and nothing is deleted locally.
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func reuploadBeforeStart_sendsOnceStarted() async throws {
        try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 1, title: "Personal")
            Reminder(id: 1, title: "Get milk", remindersListID: 1)
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        switchToEmptyEnvironment()
        syncEngine.stop()
        try await syncEngine.reuploadAllRecords()
        try await syncEngine.start()

        try await syncEngine.processPendingDatabaseChanges(scope: .private)
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        try await userDatabase.read { db in
          try #expect(RemindersList.find(1).fetchCount(db) == 1)
          try #expect(Reminder.find(1).fetchCount(db) == 1)
        }
        let listRecord = try #require(serverRecord(RemindersList.recordID(for: 1)))
        let reminderRecord = try #require(serverRecord(Reminder.recordID(for: 1)))
        #expect(reminderRecord.parent?.recordID == listRecord.recordID)
      }

      // * A list is synced.
      // * Another device changes the list's title on the server, later.
      // * 'reuploadAllRecords()' runs.
      // => The server still holds one list, and both sides keep the newer title.
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func reupload_recordAlreadyOnServer_mergesWithoutDuplicate() async throws {
        try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 1, title: "Personal")
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        let record = try syncEngine.private.database.record(for: RemindersList.recordID(for: 1))
        record.setValue("Family", forKey: "title", at: now + 1)
        _ = try syncEngine.modifyRecords(scope: .private, saving: [record])

        try await syncEngine.reuploadAllRecords()
        try await syncEngine.processPendingDatabaseChanges(scope: .private)
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        let listRecords = serverRecords().filter { $0.recordType == RemindersList.tableName }
        #expect(listRecords.count == 1)
        #expect(listRecords.first?.encryptedValues["title"] as? String == "Family")
        try await userDatabase.read { db in
          try #expect(RemindersList.find(1).fetchOne(db)?.title == "Family")
        }
      }

      // * A list is synced, then changed on the server, later.
      // * 'reuploadAllRecords()' runs while the sync engine is stopped.
      // => Once started, the collision still merges: one list, the newer title on both sides.
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func reuploadBeforeStart_recordAlreadyOnServer_merges() async throws {
        try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 1, title: "Personal")
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        let record = try syncEngine.private.database.record(for: RemindersList.recordID(for: 1))
        record.setValue("Family", forKey: "title", at: now + 1)
        _ = try syncEngine.modifyRecords(scope: .private, saving: [record])

        syncEngine.stop()
        try await syncEngine.reuploadAllRecords()
        try await syncEngine.start()
        try await syncEngine.processPendingDatabaseChanges(scope: .private)
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        let listRecords = serverRecords().filter { $0.recordType == RemindersList.tableName }
        #expect(listRecords.count == 1)
        #expect(listRecords.first?.encryptedValues["title"] as? String == "Family")
        try await userDatabase.read { db in
          try #expect(RemindersList.find(1).fetchOne(db)?.title == "Family")
        }
      }

      // * A list is synced; the app switches to an empty environment and calls 'reuploadAllRecords()'.
      // * The first save fails with 'zoneNotFound'; the zone is then created.
      // * Before the save is retried, another device saves the same list, later, to the new server.
      // => The retried save still merges: one list, the newer title on both sides, nothing dropped.
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func reupload_zoneNotFoundThenCollision_stillMerges() async throws {
        try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 1, title: "Personal")
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        switchToEmptyEnvironment()
        try await syncEngine.reuploadAllRecords()
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        #expect(serverRecords().isEmpty)
        try await syncEngine.processPendingDatabaseChanges(scope: .private)

        let otherDeviceRecord = CKRecord(
          recordType: RemindersList.tableName,
          recordID: RemindersList.recordID(for: 1)
        )
        otherDeviceRecord.setValue(1, forKey: "id", at: now + 1)
        otherDeviceRecord.setValue("Family", forKey: "title", at: now + 1)
        _ = try syncEngine.modifyRecords(scope: .private, saving: [otherDeviceRecord])

        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        let listRecords = serverRecords().filter { $0.recordType == RemindersList.tableName }
        #expect(listRecords.count == 1)
        #expect(listRecords.first?.encryptedValues["title"] as? String == "Family")
        try await userDatabase.read { db in
          try #expect(RemindersList.find(1).fetchOne(db)?.title == "Family")
        }
      }

      // * A list is synced, changed on the server, and merged by 'reuploadAllRecords()'.
      // * Later the row's save is again a new record colliding with the server's.
      // => That rejection is handled as before the reupload: the save is dropped and reported.
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func reupload_afterMerge_laterRejectionIsHandledAsBefore() async throws {
        try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 1, title: "Personal")
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        let record = try syncEngine.private.database.record(for: RemindersList.recordID(for: 1))
        record.setValue("Family", forKey: "title", at: now + 1)
        _ = try syncEngine.modifyRecords(scope: .private, saving: [record])

        try await syncEngine.reuploadAllRecords()
        try await syncEngine.processPendingDatabaseChanges(scope: .private)
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        // Forget the server record without queueing anything, then edit the row.
        try await userDatabase.write { db in
          try $_isSynchronizingChanges.withValue(true) {
            try #sql(
              """
              UPDATE \(SyncMetadata.self)
              SET "lastKnownServerRecord" = NULL, "_lastKnownServerRecordAllFields" = NULL
              WHERE "recordName" = '1:remindersLists'
              """
            )
            .execute(db)
          }
        }
        try await withDependencies {
          $0.currentTime.now += 2
        } operation: {
          try await userDatabase.userWrite { db in
            try RemindersList.find(1).update { $0.title = "Home" }.execute(db)
          }
        }
        try await withKnownIssue {
          try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        } matching: { issue in
          issue.description.contains(
            "Dropped 1 unsent 'remindersLists' save after a non-retryable CloudKit error"
          )
        }

        #expect(
          serverRecord(RemindersList.recordID(for: 1))?.encryptedValues["title"] as? String
            == "Family"
        )
        try await userDatabase.read { db in
          try #expect(RemindersList.find(1).fetchOne(db)?.title == "Home")
        }
      }

      // * A list is synced, then edited locally, later.
      // * 'reuploadAllRecords()' runs.
      // * Before the list's save goes out, a fetch delivers the older copy the server holds.
      // => The newer local edit survives the fetch and reaches the server.
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func reupload_thenOlderServerCopyFetched_keepsNewerLocalEdit() async throws {
        try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 1, title: "Personal")
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        try await withDependencies {
          $0.currentTime.now += 10
        } operation: {
          try await userDatabase.userWrite { db in
            try RemindersList.find(1).update { $0.title = "Newer local" }.execute(db)
          }
        }
        try await syncEngine.reuploadAllRecords()
        try await syncEngine.metadatabase.read { db in
          let metadata = try #require(
            try SyncMetadata.find(RemindersList.recordID(for: 1)).fetchOne(db)
          )
          #expect(!metadata.hasLastKnownServerRecord)
          let mergeBase = try #require(metadata._lastKnownServerRecordAllFields)
          #expect(mergeBase._recordChangeTag == nil)
          #expect(mergeBase.encryptedValues["title"] as? String == "Personal")
        }

        let olderServerCopy = try syncEngine.private.database.record(
          for: RemindersList.recordID(for: 1)
        )
        await syncEngine.handleEvent(
          .fetchedRecordZoneChanges(modifications: [olderServerCopy], deletions: []),
          syncEngine: syncEngine.private
        )
        try await userDatabase.read { db in
          try #expect(RemindersList.find(1).fetchOne(db)?.title == "Newer local")
        }

        try await syncEngine.processPendingDatabaseChanges(scope: .private)
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        let listRecords = serverRecords().filter { $0.recordType == RemindersList.tableName }
        #expect(listRecords.count == 1)
        #expect(listRecords.first?.encryptedValues["title"] as? String == "Newer local")
        try await userDatabase.read { db in
          try #expect(RemindersList.find(1).fetchOne(db)?.title == "Newer local")
        }
      }

      // * A list is synced, then edited locally, later.
      // * 'reuploadAllRecords()' runs; the list's save collides with the older copy on the server.
      // => The merge keeps the newer local edit, on the device and on the server.
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func reupload_localNewerThanServer_collisionKeepsLocalEdit() async throws {
        try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 1, title: "Personal")
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        try await withDependencies {
          $0.currentTime.now += 10
        } operation: {
          try await userDatabase.userWrite { db in
            try RemindersList.find(1).update { $0.title = "Newer local" }.execute(db)
          }
        }
        try await syncEngine.reuploadAllRecords()
        try await syncEngine.processPendingDatabaseChanges(scope: .private)
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        let listRecords = serverRecords().filter { $0.recordType == RemindersList.tableName }
        #expect(listRecords.count == 1)
        #expect(listRecords.first?.encryptedValues["title"] as? String == "Newer local")
        try await userDatabase.read { db in
          try #expect(RemindersList.find(1).fetchOne(db)?.title == "Newer local")
        }
      }

      // * A list and a reminder are synced; the app switches to an empty environment and calls
      //   'reuploadAllRecords()'.
      // * The reminder goes up without its list (the list's save is not in that round), so the
      //   server answers 'referenceViolation'.
      // => The reminder is not deleted locally, and it reaches the server once the list does.
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func reupload_childSentBeforeItsParent_isKeptAndUploaded() async throws {
        try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 1, title: "Personal")
            Reminder(id: 1, title: "Get milk", remindersListID: 1)
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        switchToEmptyEnvironment()
        try await syncEngine.reuploadAllRecords()
        try await syncEngine.processPendingDatabaseChanges(scope: .private)

        syncEngine.private.state.remove(
          pendingRecordZoneChanges: [.saveRecord(RemindersList.recordID(for: 1))]
        )
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        #expect(serverRecords().isEmpty)
        try await userDatabase.read { db in
          try #expect(Reminder.find(1).fetchOne(db)?.title == "Get milk")
        }

        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        try await userDatabase.read { db in
          try #expect(RemindersList.find(1).fetchCount(db) == 1)
          try #expect(Reminder.find(1).fetchOne(db)?.title == "Get milk")
        }
        let listRecord = try #require(serverRecord(RemindersList.recordID(for: 1)))
        let reminderRecord = try #require(serverRecord(Reminder.recordID(for: 1)))
        #expect(reminderRecord.parent?.recordID == listRecord.recordID)
      }

      // * A list and a reminder are synced; the app switches to an empty environment and calls
      //   'reuploadAllRecords()'.
      // * The list reaches the server alone, and another device then deletes it there.
      // * The reminder goes up and draws 'referenceViolation'; its parent is no longer on its way.
      // => The reminder's save is dropped and reported, not retried, and the row is not deleted.
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func reupload_childWhoseParentIsNotOnItsWay_isDroppedNotDeleted() async throws {
        try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 1, title: "Personal")
            Reminder(id: 1, title: "Get milk", remindersListID: 1)
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        switchToEmptyEnvironment()
        try await syncEngine.reuploadAllRecords()
        try await syncEngine.processPendingDatabaseChanges(scope: .private)

        syncEngine.private.state.remove(
          pendingRecordZoneChanges: [.saveRecord(Reminder.recordID(for: 1))]
        )
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        #expect(serverRecord(RemindersList.recordID(for: 1)) != nil)
        _ = try syncEngine.modifyRecords(
          scope: .private,
          deleting: [RemindersList.recordID(for: 1)]
        )

        syncEngine.private.state.add(
          pendingRecordZoneChanges: [.saveRecord(Reminder.recordID(for: 1))]
        )
        try await withKnownIssue {
          try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        } matching: { issue in
          issue.description.contains(
            "Dropped 1 unsent 'reminders' save after a non-retryable CloudKit error"
          )
        }
        syncEngine.private.state.assertPendingRecordZoneChanges([])
        try await userDatabase.read { db in
          try #expect(Reminder.find(1).fetchOne(db)?.title == "Get milk")
        }
      }

      // * A list and a reminder are synced; the app switches to an empty environment and calls
      //   'reuploadAllRecords()'.
      // * The list's save is dropped for good (a non-retryable error).
      // * The reminder goes up alone and draws 'referenceViolation'.
      // => The list is no longer on its way, so the reminder's save is dropped too, not retried
      //    forever, and the row is not deleted.
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func reupload_childOfDroppedParent_isDroppedNotDeleted() async throws {
        try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 1, title: "Personal")
            Reminder(id: 1, title: "Get milk", remindersListID: 1)
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        switchToEmptyEnvironment()
        try await syncEngine.reuploadAllRecords()
        try await syncEngine.processPendingDatabaseChanges(scope: .private)

        // CloudKit rejects the list's save for good; the sync engine drops it from its queue.
        syncEngine.private.state.remove(
          pendingRecordZoneChanges: [.saveRecord(RemindersList.recordID(for: 1))]
        )
        let listRecord = CKRecord(
          recordType: RemindersList.tableName,
          recordID: RemindersList.recordID(for: 1)
        )
        await withKnownIssue {
          await syncEngine.handleEvent(
            .sentRecordZoneChanges(
              savedRecords: [],
              failedRecordSaves: [(record: listRecord, error: CKError(.invalidArguments))],
              deletedRecordIDs: [],
              failedRecordDeletes: [:]
            ),
            syncEngine: syncEngine.private
          )
        } matching: { issue in
          issue.description.contains(
            "Dropped 1 unsent 'remindersLists' save after a non-retryable CloudKit error"
          )
        }

        try await withKnownIssue {
          try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        } matching: { issue in
          issue.description.contains(
            "Dropped 1 unsent 'reminders' save after a non-retryable CloudKit error"
          )
        }
        syncEngine.private.state.assertPendingRecordZoneChanges([])
        #expect(serverRecords().isEmpty)
        try await userDatabase.read { db in
          try #expect(RemindersList.find(1).fetchCount(db) == 1)
          try #expect(Reminder.find(1).fetchOne(db)?.title == "Get milk")
        }
      }

      // * A list is synced.
      // * A second list ends up in the database without sync metadata (the triggers never saw it).
      // * The app switches to an empty CloudKit environment and calls 'reuploadAllRecords()'.
      // => The second list reaches the new server too.
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func reupload_includesRowsWithoutMetadata() async throws {
        try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 1, title: "Personal")
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        // Inserted as if by the sync engine, so no change is queued, then stripped of its metadata.
        try await userDatabase.write { db in
          try $_isSynchronizingChanges.withValue(true) {
            try RemindersList.insert { RemindersList(id: 2, title: "Business") }.execute(db)
          }
          try SyncMetadata.find(RemindersList.recordID(for: 2)).delete().execute(db)
        }
        try await syncEngine.metadatabase.read { db in
          try #expect(SyncMetadata.find(RemindersList.recordID(for: 2)).fetchCount(db) == 0)
        }

        switchToEmptyEnvironment()
        try await syncEngine.reuploadAllRecords()
        try await syncEngine.processPendingDatabaseChanges(scope: .private)
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        #expect(serverRecord(RemindersList.recordID(for: 1)) != nil)
        let secondList = try #require(serverRecord(RemindersList.recordID(for: 2)))
        #expect(secondList.encryptedValues["title"] as? String == "Business")
      }

      // * A list in a zone someone else owns is shared with the user.
      // * The user has a list of their own.
      // * 'reuploadAllRecords()' runs.
      // => Only the user's own list is uploaded; the shared list stays out of the private
      //    database and the shared database is untouched.
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func reupload_leavesRecordsSharedWithMeAlone() async throws {
        let externalZone = CKRecordZone(
          zoneID: CKRecordZone.ID(
            zoneName: "external.zone",
            ownerName: "external.owner"
          )
        )
        try await syncEngine.modifyRecordZones(scope: .shared, saving: [externalZone]).notify()

        let sharedListRecord = CKRecord(
          recordType: RemindersList.tableName,
          recordID: RemindersList.recordID(for: 1, zoneID: externalZone.zoneID)
        )
        sharedListRecord.setValue(1, forKey: "id", at: now)
        sharedListRecord.setValue("Shared", forKey: "title", at: now)
        let share = CKShare(
          rootRecord: sharedListRecord,
          shareID: CKRecord.ID(
            recordName: "share-\(sharedListRecord.recordID.recordName)",
            zoneID: externalZone.zoneID
          )
        )
        try await syncEngine.modifyRecords(scope: .shared, saving: [share, sharedListRecord])
          .notify()

        try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 2, title: "Mine")
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        let sharedStorageBefore = sharedServerChangeTags()

        switchToEmptyEnvironment()
        try await syncEngine.reuploadAllRecords()
        syncEngine.shared.state.assertPendingRecordZoneChanges([])
        try await syncEngine.processPendingDatabaseChanges(scope: .private)
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)

        #expect(serverRecord(RemindersList.recordID(for: 2)) != nil)
        #expect(serverRecords().map(\.recordID.recordName) == ["2:remindersLists"])
        #expect(sharedServerChangeTags() == sharedStorageBefore)
        try await userDatabase.read { db in
          try #expect(RemindersList.find(1).fetchOne(db)?.title == "Shared")
        }
        try await syncEngine.metadatabase.read { db in
          let metadata = try #require(
            try SyncMetadata.find(RemindersList.recordID(for: 1, zoneID: externalZone.zoneID))
              .fetchOne(db)
          )
          #expect(metadata.ownerName == "external.owner")
          #expect(metadata.hasLastKnownServerRecord)
        }
      }

      private func serverRecords() -> [CKRecord] {
        container.privateCloudDatabase.state.withValue { state in
          state.storage.values.flatMap { $0.records.values }
        }
      }

      private func serverRecord(_ recordID: CKRecord.ID) -> CKRecord? {
        container.privateCloudDatabase.state.withValue { state in
          state.storage[recordID.zoneID]?.records[recordID]
        }
      }

      private func sharedServerChangeTags() -> [CKRecord.ID: Int?] {
        container.sharedCloudDatabase.state.withValue { state in
          Dictionary(
            uniqueKeysWithValues: state.storage.values
              .flatMap { $0.records.values }
              .map { ($0.recordID, $0._recordChangeTag) }
          )
        }
      }
    }
  }
#endif
