-- CreateTable
CREATE TABLE "ThreadSession" (
    "workspaceId" TEXT NOT NULL,
    "channelId" TEXT NOT NULL,
    "threadTs" TEXT NOT NULL,
    "difyConversationId" TEXT,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt" TIMESTAMP(3) NOT NULL,

    CONSTRAINT "ThreadSession_pkey" PRIMARY KEY ("workspaceId","channelId","threadTs")
);

-- CreateTable
CREATE TABLE "ThreadMessage" (
    "id" TEXT NOT NULL,
    "workspaceId" TEXT NOT NULL,
    "channelId" TEXT NOT NULL,
    "threadTs" TEXT NOT NULL,
    "messageTs" TEXT NOT NULL,
    "userId" TEXT,
    "isBot" BOOLEAN NOT NULL DEFAULT false,
    "text" TEXT NOT NULL,
    "rawJson" TEXT,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "ThreadMessage_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "ProcessedEvent" (
    "id" TEXT NOT NULL,
    "workspaceId" TEXT NOT NULL,
    "eventId" TEXT NOT NULL,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "ProcessedEvent_pkey" PRIMARY KEY ("id")
);

-- CreateIndex
CREATE INDEX "ThreadMessage_workspaceId_channelId_threadTs_idx" ON "ThreadMessage"("workspaceId", "channelId", "threadTs");

-- CreateIndex
CREATE UNIQUE INDEX "ThreadMessage_workspaceId_channelId_messageTs_key" ON "ThreadMessage"("workspaceId", "channelId", "messageTs");

-- CreateIndex
CREATE UNIQUE INDEX "ProcessedEvent_workspaceId_eventId_key" ON "ProcessedEvent"("workspaceId", "eventId");

-- AddForeignKey
ALTER TABLE "ThreadMessage" ADD CONSTRAINT "ThreadMessage_workspaceId_channelId_threadTs_fkey" FOREIGN KEY ("workspaceId", "channelId", "threadTs") REFERENCES "ThreadSession"("workspaceId", "channelId", "threadTs") ON DELETE CASCADE ON UPDATE CASCADE;
