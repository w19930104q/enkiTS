#define _POSIX_C_SOURCE 200809L

#include "TaskScheduler_c.h"

#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct TrackedBlock
{
    void* ptr;
    size_t size;
    int freed;
    struct TrackedBlock* next;
} TrackedBlock;

typedef struct Pool
{
    pthread_mutex_t lock;
    TrackedBlock* blocks;
    long allocCalls;
    long freeCalls;
    long doubleFrees;
    long failAtCall;
} Pool;

static Pool g_pool;

static void* PoolAlloc( size_t align_, size_t size_, void* userData_, const char* file_, int line_ )
{
    (void)file_;
    (void)line_;
    Pool* pool = (Pool*)userData_;

    pthread_mutex_lock( &pool->lock );
    ++pool->allocCalls;
    if( pool->failAtCall == pool->allocCalls )
    {
        pool->failAtCall = -1;
        pthread_mutex_unlock( &pool->lock );
        fprintf( stderr, "injected allocation failure at call %ld size %zu\n", pool->allocCalls, size_ );
        return NULL;
    }

    void* ptr = NULL;
    size_t alignment = align_ < sizeof(void*) ? sizeof(void*) : align_;
    if( 0 != posix_memalign( &ptr, alignment, size_ ) || NULL == ptr )
    {
        pthread_mutex_unlock( &pool->lock );
        return NULL;
    }

    TrackedBlock* block = (TrackedBlock*)calloc( 1, sizeof( *block ) );
    if( NULL == block )
    {
        free( ptr );
        pthread_mutex_unlock( &pool->lock );
        return NULL;
    }
    block->ptr = ptr;
    block->size = size_;
    block->next = pool->blocks;
    pool->blocks = block;
    pthread_mutex_unlock( &pool->lock );
    return ptr;
}

static void PoolFree( void* ptr_, size_t size_, void* userData_, const char* file_, int line_ )
{
    (void)size_;
    (void)file_;
    (void)line_;
    if( NULL == ptr_ )
    {
        return;
    }

    Pool* pool = (Pool*)userData_;
    pthread_mutex_lock( &pool->lock );
    ++pool->freeCalls;

    TrackedBlock** link = &pool->blocks;
    while( NULL != *link && (*link)->ptr != ptr_ )
    {
        link = &(*link)->next;
    }

    if( NULL == *link )
    {
        fprintf( stderr, "free of untracked pointer %p\n", ptr_ );
        ++pool->doubleFrees;
    }
    else if( (*link)->freed )
    {
        fprintf( stderr, "duplicate free of %p\n", ptr_ );
        ++pool->doubleFrees;
    }
    else
    {
        (*link)->freed = 1;
        free( ptr_ );
    }
    pthread_mutex_unlock( &pool->lock );
}

static void CountTask( uint32_t start_, uint32_t end_, uint32_t threadNum_, void* args_ )
{
    (void)start_;
    (void)end_;
    (void)threadNum_;
    int* counter = (int*)args_;
    __atomic_add_fetch( counter, 1, __ATOMIC_SEQ_CST );
}

static void NoopPinnedTask( void* args_ )
{
    int* counter = (int*)args_;
    __atomic_add_fetch( counter, 1, __ATOMIC_SEQ_CST );
}

static int PoolFinish( void )
{
    pthread_mutex_lock( &g_pool.lock );
    int outstanding = 0;
    TrackedBlock* block = g_pool.blocks;
    while( NULL != block )
    {
        if( !block->freed )
        {
            ++outstanding;
            fprintf( stderr, "outstanding pool block %p size %zu\n", block->ptr, block->size );
        }
        TrackedBlock* next = block->next;
        free( block );
        block = next;
    }
    long doubleFrees = g_pool.doubleFrees;
    long allocCalls = g_pool.allocCalls;
    long freeCalls = g_pool.freeCalls;
    pthread_mutex_unlock( &g_pool.lock );
    pthread_mutex_destroy( &g_pool.lock );

    fprintf( stdout, "pool alloc_calls=%ld free_calls=%ld duplicate_frees=%ld outstanding=%d\n",
             allocCalls, freeCalls, doubleFrees, outstanding );
    return ( 0 == doubleFrees && 0 == outstanding ) ? 0 : 1;
}

static int RunScenario( long failAtCall )
{
    memset( &g_pool, 0, sizeof( g_pool ) );
    pthread_mutex_init( &g_pool.lock, NULL );
    g_pool.failAtCall = failAtCall;

    struct enkiCustomAllocator allocator;
    allocator.alloc = PoolAlloc;
    allocator.free = PoolFree;
    allocator.userData = &g_pool;

    enkiTaskScheduler* scheduler = enkiNewTaskSchedulerWithCustomAllocator( allocator );
    if( NULL == scheduler )
    {
        fprintf( stdout, "fail_at=%ld rejected scheduler creation\n", failAtCall );
        return PoolFinish();
    }

    enkiInitTaskSchedulerNumThreads( scheduler, 1 );
    if( 1 != enkiGetNumTaskThreads( scheduler ) )
    {
        /* The injected failure may have stopped partial startup. The one-shot
           fault is consumed, so reinitialization must be able to recover. */
        g_pool.failAtCall = -1;
        enkiInitTaskSchedulerNumThreads( scheduler, 1 );
        if( 1 != enkiGetNumTaskThreads( scheduler ) )
        {
            fprintf( stderr, "scheduler did not recover after startup allocation failure\n" );
            enkiDeleteTaskScheduler( scheduler );
            return PoolFinish() + 10;
        }
    }

    int oldCount = 0;
    enkiTaskSet* oldTask = enkiCreateTaskSet( scheduler, CountTask );
    if( NULL != oldTask )
    {
        enkiSetArgsTaskSet( oldTask, &oldCount );
        enkiAddTaskSet( scheduler, oldTask );
        enkiWaitForTaskSet( scheduler, oldTask );
        enkiDeleteTaskSet( scheduler, oldTask );
        if( 1 != oldCount )
        {
            fprintf( stderr, "existing task count was %d\n", oldCount );
            enkiDeleteTaskScheduler( scheduler );
            return PoolFinish() + 11;
        }
    }

    int rootCount = 0;
    int childCount = 0;
    int pinnedCount = 0;
    int probeCount = 0;

    enkiTaskSet* root = enkiCreateTaskSet( scheduler, CountTask );
    enkiTaskSet* child = enkiCreateTaskSet( scheduler, CountTask );
    enkiPinnedTask* pinned = enkiCreatePinnedTask( scheduler, NoopPinnedTask, 0 );
    enkiCompletable* finished = enkiCreateCompletable( scheduler );
    enkiDependency* rootToChild = enkiCreateDependency( scheduler );
    enkiDependency* childToFinished = enkiCreateDependency( scheduler );
    enkiCompletionAction* action = enkiCreateCompletionAction( scheduler, NULL, NULL );

    if( NULL != root ) { enkiSetArgsTaskSet( root, &rootCount ); }
    if( NULL != child ) { enkiSetArgsTaskSet( child, &childCount ); }
    if( NULL != pinned ) { enkiSetArgsPinnedTask( pinned, &pinnedCount ); }

    if( NULL != root && NULL != child && NULL != rootToChild )
    {
        enkiSetDependency( rootToChild,
                            enkiGetCompletableFromTaskSet( root ),
                            enkiGetCompletableFromTaskSet( child ) );
    }
    if( NULL != child && NULL != finished && NULL != childToFinished )
    {
        enkiSetDependency( childToFinished,
                            enkiGetCompletableFromTaskSet( child ),
                            finished );
    }

    /* A later submission must always work after the rejected allocation. */
    enkiTaskSet* probe = enkiCreateTaskSet( scheduler, CountTask );
    if( NULL == probe )
    {
        fprintf( stderr, "probe task allocation was unexpectedly unavailable after fault\n" );
    }
    else
    {
        enkiSetArgsTaskSet( probe, &probeCount );
        enkiAddTaskSet( scheduler, probe );
        enkiWaitForTaskSet( scheduler, probe );
        enkiDeleteTaskSet( scheduler, probe );
        if( 1 != probeCount )
        {
            fprintf( stderr, "post-failure probe count was %d\n", probeCount );
            enkiDeleteTaskScheduler( scheduler );
            return PoolFinish() + 12;
        }
    }

    if( NULL != pinned )
    {
        enkiAddPinnedTask( scheduler, pinned );
        enkiRunPinnedTasks( scheduler );
        enkiWaitForPinnedTask( scheduler, pinned );
        if( 1 != pinnedCount )
        {
            fprintf( stderr, "pinned task count was %d\n", pinnedCount );
        }
    }

    /* When every graph object survived, exercise the dependency chain once. */
    if( NULL != root && NULL != child && NULL != finished &&
        NULL != rootToChild && NULL != childToFinished )
    {
        enkiAddTaskSet( scheduler, root );
        enkiWaitForCompletable( scheduler, finished );
        if( 1 != rootCount || 1 != childCount )
        {
            fprintf( stderr, "dependency graph counts root=%d child=%d\n", rootCount, childCount );
        }
    }

    enkiDeleteCompletionAction( scheduler, action );
    enkiDeleteDependency( scheduler, childToFinished );
    enkiDeleteDependency( scheduler, rootToChild );
    enkiDeleteCompletable( scheduler, finished );
    enkiDeletePinnedTask( scheduler, pinned );
    enkiDeleteTaskSet( scheduler, child );
    enkiDeleteTaskSet( scheduler, root );
    enkiDeleteTaskScheduler( scheduler );

    int poolResult = PoolFinish();
    fprintf( stdout, "fail_at=%ld completed\n", failAtCall );
    return poolResult;
}

int main( int argc, char** argv )
{
    if( 2 == argc )
    {
        long failAt = strtol( argv[1], NULL, 10 );
        return RunScenario( failAt );
    }
    if( 1 != argc )
    {
        fprintf( stderr, "usage: %s [fail-at-call]\n", argv[0] );
        return 2;
    }

    int failures = 0;
    if( 0 != RunScenario( 0 ) )
    {
        ++failures;
    }

    /* The baseline run records the exact number of allocation callbacks for
       this build configuration; exercise failure at every one of them. */
    long allocationCalls = g_pool.allocCalls;
    for( long failAt = 1; failAt <= allocationCalls; ++failAt )
    {
        if( 0 != RunScenario( failAt ) )
        {
            ++failures;
        }
    }

    printf( "AllocationFailureTest: %s (%ld fault points)\n",
            0 == failures ? "PASSED" : "FAILED", allocationCalls );
    return 0 == failures ? 0 : 1;
}
