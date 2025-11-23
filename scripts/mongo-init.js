// MongoDB Initialization Script
// This script runs when MongoDB container starts for the first time

print('===== Starting MongoDB Initialization =====');

// Switch to admin database
db = db.getSiblingDB('admin');

// Create admin user (if not exists)
if (!db.getUser('admin')) {
    db.createUser({
        user: 'admin',
        pwd: process.env.MONGO_INITDB_ROOT_PASSWORD || 'admin_password',
        roles: [
            { role: 'userAdminAnyDatabase', db: 'admin' },
            { role: 'readWriteAnyDatabase', db: 'admin' },
            { role: 'dbAdminAnyDatabase', db: 'admin' },
            { role: 'clusterAdmin', db: 'admin' }
        ]
    });
    print('✓ Admin user created');
} else {
    print('✓ Admin user already exists');
}

// Switch to application database
db = db.getSiblingDB('streamprocessor');

// Create application user (if not exists)
if (!db.getUser('streamprocessor')) {
    db.createUser({
        user: 'streamprocessor',
        pwd: process.env.MONGO_PASSWORD || 'stream_password',
        roles: [
            { role: 'readWrite', db: 'streamprocessor' },
            { role: 'dbAdmin', db: 'streamprocessor' }
        ]
    });
    print('✓ Application user created');
} else {
    print('✓ Application user already exists');
}

// Create collections
print('Creating collections...');

// Articles collection
if (!db.getCollectionNames().includes('articles')) {
    db.createCollection('articles', {
        validator: {
            $jsonSchema: {
                bsonType: 'object',
                required: ['title', 'url', 'source', 'publishedAt', 'fetchedAt'],
                properties: {
                    title: {
                        bsonType: 'string',
                        description: 'Article title - required'
                    },
                    content: {
                        bsonType: 'string',
                        description: 'Article content'
                    },
                    summary: {
                        bsonType: 'string',
                        description: 'AI-generated summary'
                    },
                    url: {
                        bsonType: 'string',
                        description: 'Article URL - required and must be unique'
                    },
                    source: {
                        bsonType: 'string',
                        description: 'Article source - required'
                    },
                    author: {
                        bsonType: 'string',
                        description: 'Article author'
                    },
                    priority: {
                        bsonType: 'string',
                        enum: ['urgent', 'high', 'medium', 'low'],
                        description: 'Article priority level'
                    },
                    topics: {
                        bsonType: 'array',
                        items: {
                            bsonType: 'string'
                        },
                        description: 'Article topics/categories'
                    },
                    sentiment: {
                        bsonType: 'object',
                        properties: {
                            score: { bsonType: 'double' },
                            label: { bsonType: 'string' },
                            confidence: { bsonType: 'double' },
                            subjectivity: { bsonType: 'double' }
                        }
                    },
                    isBreakingNews: {
                        bsonType: 'bool',
                        description: 'Whether this is breaking news'
                    },
                    publishedAt: {
                        bsonType: 'date',
                        description: 'Publication date - required'
                    },
                    fetchedAt: {
                        bsonType: 'date',
                        description: 'Fetch date - required'
                    },
                    processedAt: {
                        bsonType: 'date',
                        description: 'Processing date'
                    },
                    processingTimeMs: {
                        bsonType: 'long',
                        description: 'Processing time in milliseconds'
                    }
                }
            }
        }
    });
    print('✓ Articles collection created with schema validation');
} else {
    print('✓ Articles collection already exists');
}

// Create indexes for articles collection
print('Creating indexes...');

// Unique index on URL
db.articles.createIndex({ url: 1 }, { unique: true, name: 'idx_url_unique' });
print('✓ Created unique index on URL');

// Compound index for queries
db.articles.createIndex(
    { source: 1, publishedAt: -1 },
    { name: 'idx_source_published' }
);
print('✓ Created compound index on source and publishedAt');

// Index for breaking news queries
db.articles.createIndex(
    { isBreakingNews: 1, publishedAt: -1 },
    { name: 'idx_breaking_published' }
);
print('✓ Created index for breaking news queries');

// Index for topic queries
db.articles.createIndex({ topics: 1 }, { name: 'idx_topics' });
print('✓ Created index on topics');

// Index for priority queries
db.articles.createIndex(
    { priority: 1, publishedAt: -1 },
    { name: 'idx_priority_published' }
);
print('✓ Created index on priority');

// Text index for full-text search
db.articles.createIndex(
    { title: 'text', content: 'text', summary: 'text' },
    {
        name: 'idx_text_search',
        weights: {
            title: 10,
            summary: 5,
            content: 1
        }
    }
);
print('✓ Created text index for full-text search');

// Index for fetchedAt (useful for cleanup)
db.articles.createIndex({ fetchedAt: 1 }, { name: 'idx_fetched' });
print('✓ Created index on fetchedAt');

// Index for processedAt (useful for analytics)
db.articles.createIndex({ processedAt: 1 }, { name: 'idx_processed' });
print('✓ Created index on processedAt');

// Create statistics collection
if (!db.getCollectionNames().includes('statistics')) {
    db.createCollection('statistics');
    print('✓ Statistics collection created');
}

// Create indexes for statistics
db.statistics.createIndex({ timestamp: 1 }, { expireAfterSeconds: 2592000, name: 'idx_stats_ttl' });
print('✓ Created TTL index on statistics (30 days retention)');

// Create user preferences collection
if (!db.getCollectionNames().includes('user_preferences')) {
    db.createCollection('user_preferences');
    db.user_preferences.createIndex({ userId: 1 }, { unique: true, name: 'idx_user_id' });
    print('✓ User preferences collection created');
}

// Insert initial statistics document
db.statistics.insertOne({
    timestamp: new Date(),
    totalArticles: 0,
    articlesProcessedToday: 0,
    averageProcessingTime: 0,
    errorCount: 0,
    systemStatus: 'initialized'
});
print('✓ Initial statistics document inserted');

// Configure capped collection for audit logs
if (!db.getCollectionNames().includes('audit_logs')) {
    db.createCollection('audit_logs', {
        capped: true,
        size: 104857600, // 100MB
        max: 100000
    });
    print('✓ Audit logs capped collection created (100MB, max 100k docs)');
}

// Create index for audit logs
db.audit_logs.createIndex({ timestamp: -1 }, { name: 'idx_audit_timestamp' });
print('✓ Created index on audit logs timestamp');

// Enable profiling for slow queries (optional, for development)
// db.setProfilingLevel(1, { slowms: 100 });
// print('✓ Profiling enabled for queries slower than 100ms');

// Print collection stats
print('\n===== Collection Statistics =====');
db.getCollectionNames().forEach(function(collName) {
    var stats = db[collName].stats();
    print(collName + ': ' + stats.count + ' documents, ' +
          (stats.size / 1024 / 1024).toFixed(2) + ' MB');
});

// Print index information
print('\n===== Articles Collection Indexes =====');
db.articles.getIndexes().forEach(function(idx) {
    print('- ' + idx.name + ': ' + JSON.stringify(idx.key));
});

print('\n===== MongoDB Initialization Complete =====');
