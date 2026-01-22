-- CreateTable
CREATE TABLE "ThreadSession" (
    "workspaceId" TEXT NOT NULL,
    "channelId" TEXT NOT NULL,
    "threadTs" TEXT NOT NULL,
    "difyConversationId" TEXT,
    "createdAt" DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt" DATETIME NOT NULL,

    PRIMARY KEY ("workspaceId", "channelId", "threadTs")
);

-- CreateTable
CREATE TABLE "ThreadMessage" (
    "id" TEXT NOT NULL PRIMARY KEY,
    "workspaceId" TEXT NOT NULL,
    "channelId" TEXT NOT NULL,
    "threadTs" TEXT NOT NULL,
    "messageTs" TEXT NOT NULL,
    "userId" TEXT,
    "isBot" BOOLEAN NOT NULL DEFAULT false,
    "text" TEXT NOT NULL,
    "rawJson" TEXT,
    "createdAt" DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT "ThreadMessage_workspaceId_channelId_threadTs_fkey" FOREIGN KEY ("workspaceId", "channelId", "threadTs") REFERENCES "ThreadSession" ("workspaceId", "channelId", "threadTs") ON DELETE CASCADE ON UPDATE CASCADE
);

-- CreateTable
CREATE TABLE "ProcessedEvent" (
    "id" TEXT NOT NULL PRIMARY KEY,
    "workspaceId" TEXT NOT NULL,
    "eventId" TEXT NOT NULL,
    "createdAt" DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- CreateIndex
CREATE INDEX "ThreadMessage_workspaceId_channelId_threadTs_idx" ON "ThreadMessage"("workspaceId", "channelId", "threadTs");

-- CreateIndex
CREATE UNIQUE INDEX "ThreadMessage_workspaceId_channelId_messageTs_key" ON "ThreadMessage"("workspaceId", "channelId", "messageTs");

-- CreateIndex
CREATE UNIQUE INDEX "ProcessedEvent_workspaceId_eventId_key" ON "ProcessedEvent"("workspaceId", "eventId");
