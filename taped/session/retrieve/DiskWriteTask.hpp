/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "RecallMemoryManager.hpp"
#include "RecallReportPacker.hpp"
#include "taped/file/FileWriter.hpp"
#include "taped/session/TapeSessionTracker.hpp"
#include "taped/session/pipeline/DataConsumer.hpp"
#include "taped/session/pipeline/DataPipeline.hpp"
#include "taped/session/pipeline/DiskStats.hpp"

#include <memory>

namespace cta::tape::daemon {

class MemBlock;

/**
 * The DiskWriteFileTask is responsible to write a single file onto disk as part of a recall
 * session. Being a consumer of memory blocks, it inherits from the DataConsumer class. It also
 * inherits several methods from the DiskWriteTask (TODO: do we really need this base class?).
 */
class DiskWriteTask : public DataConsumer {
public:
  /**
   * Constructor
   * @param file: All we need to know about the file we  are recalling
   * @param mm: memory manager of the session
   */
  DiskWriteTask(cta::RetrieveJob* retrieveJob, RecallMemoryManager& mm);

  /**
   * Main routine: takes each memory block in the fifo and writes it to disk
   * @return true if the file has been successfully written false otherwise.
   */
  virtual bool execute(RecallReportPacker& reporter,
                       cta::log::LogContext& lc,
                       cta::disk::DiskFileFactory& fileFactory,
                       TapeSessionTracker& tracker,
                       int threadID);

  /**
   * Allows client code to return a reusable memory block. Should not been called
   * @return the pointer to the memory block that can be reused
   */
  MemBlock* getFreeBlock() final;

  /**
   * Function used to enqueue a new memory block holding data to be written to disk
   * @param mb: corresponding memory block
   */
  void pushDataBlock(MemBlock* mb) final;

  /**
   * Destructor (also waiting for the end of the write operation)
   */
  ~DiskWriteTask() final;

  /**
   * Return the stats of the tasks. Should be call after execute
   * (otherwise, it is pointless)
   * @return
   */
  const DiskStats& getTaskStats() const;

private:
  /**
   * Stats to measue how long it takes to write on disk
   */
  DiskStats m_stats;

  /**
   * This function will check the consistency of the mem block and
   * throw exception is something goes wrong
   * @param mb The mem block to check
   * @param blockId The block id the mem blopck should be at
   * @param lc FOr logging
   */
  void checkErrors(MemBlock* mb, uint64_t blockId, cta::log::LogContext& lc) const;

  /**
   * In case of error, it will spin on the blocks until we reach the end
   * in order to push them back into the memory manager.
   * Blocks until the end-of-file marker arrives.
   */
  void releaseAllMemoryBlocks();

  /**
   * The fifo containing the memory blocks holding data to be written to disk
   */
  cta::threading::BlockingQueue<MemBlock*> m_fifo;

  /**
   * All we need to know about the file we are currently recalling
   */
  std::unique_ptr<cta::RetrieveJob> m_retrieveJob;

  /**
   * Reference to the Memory Manager in use
   */
  RecallMemoryManager& m_memManager;

  /**
   * Mutex forcing serial access to the fifo
   */
  cta::threading::Mutex m_producerProtection;

  /**
   * log into lc all m_stats parameters with the given message at the given level
   */
  void logWithStat(cta::log::Level level, std::string_view msg, cta::log::LogContext& lc) const;
};

}  // namespace cta::tape::daemon
