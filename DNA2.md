<div id="package-header">

-   [Contents](index.html)
-   [Index](doc-index.html)

dna-ms4-0.1: DSL constructions for radio astronomy imaging with a focus
on data movement and optimization

</div>

<div id="content">

<div id="module-header">

  -------------- -------------
  Safe Haskell   None
  Language       Haskell2010
  -------------- -------------

DNA

</div>

<div id="table-of-contents">

Contents

-   [DNA monad](#g:1)
-   [Kernels](#g:2)
-   [Actors](#g:3)
-   [Spawning](#g:4)
    -   [Eval](#g:5)
    -   [Spawn parameters](#g:6)
    -   [Resources](#g:7)
    -   [Function to spawn new actors](#g:8)
    -   [Shell](#g:9)
-   [Connecting actors](#g:10)
-   [Promises](#g:11)
-   [Reexports](#g:12)

</div>

<div id="description">

Description

<div class="doc">

DNA programs are composed of actors and channels. DNA provides means for
defining an abstract data flow graph using programming language
primitives.

Actors are executed concurrently, don't share state and can only
communicate using a restricted message passing scheme.

Every actor can receive either one or many inputs of the same type and
produce either one or multiple outputs. This depends on the type of the
actor: For example, a single `Actor` will only ever accept one input
parameter and produce one result. On the other hand, a group of `Actor`s
will produce an unordered set of values of same type. Finally, a
`CollectActor` receives a group of values while producing a single
result. In general, actors have no knowledge where their input
parameters come from or where result will be sent, these connections
will be made from the outside.

Actors are spawned hierarchically, so every actor but the first will be
created by a parent actor. Communication is forced to flow along these
hierarchies: Both inputs and results can only be sent to and received
from either the parent actor or sibling actors on the same level.

Furthermore, DNA offers the possibility to spawn *groups* of actors.
Every actor in a group will run the same code, but using different input
parameters. To distinguish actors in a group, they get assigned ranks
from *0* to *N-1*. Conceptually, a group of actors is treated as single
actor which runs on several execution elements simultaneously.

To illustrate this, here is example of distributed dot product. We
assume that `ddpComputeVector`, `ddpReadVector` and `splitSlice` are
already defined:

    -- Calculate dot product of slice of full vector
    ddpProductSlice = actor $ \(fullSlice) -> duration "vector slice" $ do
       -- Calculate offsets
       slices <- scatterSlice <$> groupSize
       slice  <- (slices !!)  <$> rank
       -- First we need to generate files on tmpfs
       fname <- duration "generate" $ eval ddpGenerateVector n
       -- Start local processes
       shellVA <- startActor (N 0) $ useLocal >> return $(mkStaticClosure 'ddpComputeVector)
       shellVB <- startActor (N 0) $ useLocal >> return $(mkStaticClosure 'ddpReadVector)
       -- Connect actors
       sendParam slice              shellVA
       sendParam (fname, Slice 0 n) shellVB
       futVA <- delay Local shellVA
       futVB <- delay Local shellVB
       -- Await results
       va <- duration "receive compute" $ await futVA
       vb <- duration "receive read"    $ await futVB
       -- Clean up, compute sum
       kernel "compute sum" [FloatHint 0 (2 * fromIntegral n)] $
         return (S.sum $ S.zipWith (*) va vb :: Double)

    -- Calculate dot product of full vector
    ddpDotProduct :: Actor Int64 Double
    ddpDotProduct = actor $ \size -> do
        -- Chunk & send out
        shell <- startGroup (Frac 1) (NNodes 1) $ do
            useLocal
            return $(mkStaticClosure 'ddpProductSlice)
        broadcast (Slice 0 size) shell
        -- Collect results
        partials <- delayGroup shell
        duration "collecting vectors" $ gather partials (+) 0

    main :: IO ()
    main = dnaRun (...) $
      liftIO . print =<<  eval ddpDotProduct (400*1000*1000)

This generates an actor tree of the following shape:

            ddpDotProduct
                  |
           ddpProductSlice
           /             \
    ddpComputeVector  ddpReadVector

Here `ddpDotProduct` is a single actor, which takes exactly one
parameter `size` and produces exactly the sum as its output. On the
other hand, `ddpProductSlice` is an actor group, which sums up a portion
of the full dot-product. Each actor in group spawns two child actors:
`ddpComputeVector` and `ddpReadVector` are two child actors, which for
our example are supposed to generate or read the requested vector slice
from the hard desk, respectively.

### Scheduling data flow programs for execution.

Scheduling, spawning and generation of the runtime data flow graph are
handled separately. The starting point for scheduling is the cluster
architecture descriptor, which describes the resources available to the
program.

For DNA, we are using the following simple algorithm: First a control
actor starts the program. It's actor which passed to `runDna` as
parameter. This actor will be assigned exclusively all resources
available to the program, which it can then in turn allocate to it spawn
child actors. When a child actor finishes execution (either normally or
abnormally), its resources are returned to parent actor's resource pool
and can be reused.

### High Availability

We must account for the fact that every actor could fail at any point.
This could not only happen because of hardware failures, but also due to
programming errors. In order to maintain the liveness of the data flow
network, we must detect such failures, no matter the concrete reason. In
the worst case, our only choice is to simply terminate all child
processes and propagate the error to actors which depend on the failed
actor. This approach is obviously problematic for achieving fault
tolerance since we always have a single point of failure.

To improve stability, we need to make use of special cases. For example,
let us assume that a single actor instance in large group fails. Then in
some case it makes sense to simply ignore the failure and discard the
partial result. This is the "failout" model. To use these semantics in
the DNA program, all we need to do is to specify `failout` when spawning
the actor with `startGroup`. To make use of failout example above should
be changed to:

        ...
        shell <- startGroup (Frac 1) (NNodes 1) $ do
            useLocal
            failout
            return $(mkStaticClosure 'ddpProductSlice)
        ...

Another important recovery technique is restarting failed processes.
This obviously loses the current state of the restarted process, so any
accumulated data is lost. In the current design, we only support this
approach for `CollectActor`s. Similarly only change to program is
addition of `respawnOnFail` to parameters of actors.

### Logging

DNA programs write logs to directory
`~/_dna/logs/PID-u/{N}/program-name.eventlog` if it was started using
UNIX startup or `~/_dna/logs/SLURM_JOB_ID-s/{N}/program-name.eventlog`
if it was started by SLURM (see `runDna` for detail of starting DNA
program). They're stored in GHC's eventlog format.

### Profiling

For maintaing a robust system performance, we track the performance of
all actors and channels. This should allow us to assess exactly how
performance is shaped by not only scheduling and resource allocation,
but also performance of individual software and hardware components. For
example, we might decide to change the scheduling with the goal of
eliminating idle times, optimise kernels better or decide to run a
kernel on more suitable computation hardware were available.

However, in order to facilitate making informed decisions about such
changes, it is not only important to collect raw performance numbers
such as time spent or memory consumed. For understanding the performance
of the whole system we need to put our measurements into context. This
means that we should associate them from the ground up with the data
flow structure of the program.

Our approach is therefore to implement profiling as an integral service
of the DNA runtime. The generated profile will automatically track the
overall performance of the system, capturing timings of all involved
actors and channels. Furthermore, wherever possible the data flow
program should contribute extra information about its activity, such as
number of floating point operations expected or amount of raw data
transferred. In the end, we will use the key performance metrics derived
from these values in order to visualise the whole system performance in
a way that will hopefully allow for painless optimisation of the whole
system.

</div>

</div>

<div id="synopsis">

Synopsis

-   <span class="keyword">data</span> [DNA](#t:DNA) a
-   [dnaRun](#v:dnaRun) :: (RemoteTable -&gt; RemoteTable) -&gt;
    [DNA](DNA.html#t:DNA) () -&gt; IO ()
-   [rank](#v:rank) :: [DNA](DNA.html#t:DNA) Int
-   [groupSize](#v:groupSize) :: [DNA](DNA.html#t:DNA) Int
-   [logMessage](#v:logMessage) :: String -&gt; [DNA](DNA.html#t:DNA) ()
-   [duration](#v:duration) :: String -&gt; [DNA](DNA.html#t:DNA) a
    -&gt; [DNA](DNA.html#t:DNA) a
-   <span class="keyword">data</span> [Kern](#t:Kern) a
-   [kernel](#v:kernel) :: String -&gt;
    \[[ProfileHint](DNA.html#t:ProfileHint)\] -&gt;
    [Kern](DNA.html#t:Kern) a -&gt; [DNA](DNA.html#t:DNA) a
-   [unboundKernel](#v:unboundKernel) :: String -&gt;
    \[[ProfileHint](DNA.html#t:ProfileHint)\] -&gt;
    [Kern](DNA.html#t:Kern) a -&gt; [DNA](DNA.html#t:DNA) a
-   <span class="keyword">data</span> [ProfileHint](#t:ProfileHint)
    -   = [FloatHint](#v:FloatHint) {
        -   [hintFloatOps](#v:hintFloatOps) :: !Int
        -   [hintDoubleOps](#v:hintDoubleOps) :: !Int

        }
    -   | [MemHint](#v:MemHint) {
        -   [hintMemoryReadBytes](#v:hintMemoryReadBytes) :: !Int

        }
    -   | [IOHint](#v:IOHint) {
        -   [hintReadBytes](#v:hintReadBytes) :: !Int
        -   [hintWriteBytes](#v:hintWriteBytes) :: !Int

        }
    -   | [HaskellHint](#v:HaskellHint) {
        -   [hintAllocation](#v:hintAllocation) :: !Int

        }
    -   | [CUDAHint](#v:CUDAHint) {
        -   [hintCopyBytesHost](#v:hintCopyBytesHost) :: !Int
        -   [hintCopyBytesDevice](#v:hintCopyBytesDevice) :: !Int
        -   [hintCudaFloatOps](#v:hintCudaFloatOps) :: !Int
        -   [hintCudaDoubleOps](#v:hintCudaDoubleOps) :: !Int

        }
-   [floatHint](#v:floatHint) :: [ProfileHint](DNA.html#t:ProfileHint)
-   [memHint](#v:memHint) :: [ProfileHint](DNA.html#t:ProfileHint)
-   [ioHint](#v:ioHint) :: [ProfileHint](DNA.html#t:ProfileHint)
-   [haskellHint](#v:haskellHint) ::
    [ProfileHint](DNA.html#t:ProfileHint)
-   [cudaHint](#v:cudaHint) :: [ProfileHint](DNA.html#t:ProfileHint)
-   <span class="keyword">data</span> [Actor](#t:Actor) a b
-   [actor](#v:actor) :: (Serializable a, Serializable b) =&gt; (a -&gt;
    [DNA](DNA.html#t:DNA) b) -&gt; [Actor](DNA.html#t:Actor) a b
-   <span class="keyword">data</span> [CollectActor](#t:CollectActor) a
    b
-   [collectActor](#v:collectActor) :: (Serializable a, Serializable b,
    Serializable s) =&gt; (s -&gt; a -&gt; [Kern](DNA.html#t:Kern) s)
    -&gt; [Kern](DNA.html#t:Kern) s -&gt; (s -&gt;
    [Kern](DNA.html#t:Kern) b) -&gt;
    [CollectActor](DNA.html#t:CollectActor) a b
-   [eval](#v:eval) :: (Serializable a, Serializable b) =&gt;
    [Actor](DNA.html#t:Actor) a b -&gt; a -&gt; [DNA](DNA.html#t:DNA) b
-   [evalClosure](#v:evalClosure) :: (Typeable a, Typeable b) =&gt;
    Closure ([Actor](DNA.html#t:Actor) a b) -&gt; a -&gt;
    [DNA](DNA.html#t:DNA) b
-   <span class="keyword">data</span> [Spawn](#t:Spawn) a
-   [useLocal](#v:useLocal) :: [Spawn](DNA.html#t:Spawn) ()
-   [failout](#v:failout) :: [Spawn](DNA.html#t:Spawn) ()
-   [respawnOnFail](#v:respawnOnFail) :: [Spawn](DNA.html#t:Spawn) ()
-   [debugFlags](#v:debugFlags) :: \[[DebugFlag](DNA.html#t:DebugFlag)\]
    -&gt; [Spawn](DNA.html#t:Spawn) ()
-   <span class="keyword">data</span> [DebugFlag](#t:DebugFlag)
    -   = [CrashProbably](#v:CrashProbably) Double
    -   | [EnableDebugPrint](#v:EnableDebugPrint) Bool
-   <span class="keyword">data</span> [Res](#t:Res)
    -   = [N](#v:N) Int
    -   | [Frac](#v:Frac) Double
-   <span class="keyword">data</span> [ResGroup](#t:ResGroup)
    -   = [NWorkers](#v:NWorkers) Int
    -   | [NNodes](#v:NNodes) Int
-   <span class="keyword">data</span> [Location](#t:Location)
    -   = [Remote](#v:Remote)
    -   | [Local](#v:Local)
-   [availableNodes](#v:availableNodes) :: [DNA](DNA.html#t:DNA) Int
-   [waitForResources](#v:waitForResources) :: [Shell](DNA.html#t:Shell)
    a b -&gt; [DNA](DNA.html#t:DNA) ()
-   [startActor](#v:startActor) :: (Serializable a, Serializable b)
    =&gt; [Res](DNA.html#t:Res) -&gt; [Spawn](DNA.html#t:Spawn) (Closure
    ([Actor](DNA.html#t:Actor) a b)) -&gt; [DNA](DNA.html#t:DNA)
    ([Shell](DNA.html#t:Shell) ([Val](DNA.html#t:Val) a)
    ([Val](DNA.html#t:Val) b))
-   [startGroup](#v:startGroup) :: (Serializable a, Serializable b)
    =&gt; [Res](DNA.html#t:Res) -&gt; [ResGroup](DNA.html#t:ResGroup)
    -&gt; [Spawn](DNA.html#t:Spawn) (Closure ([Actor](DNA.html#t:Actor)
    a b)) -&gt; [DNA](DNA.html#t:DNA) ([Shell](DNA.html#t:Shell)
    ([Scatter](DNA.html#t:Scatter) a) ([Grp](DNA.html#t:Grp) b))
-   [startCollector](#v:startCollector) :: (Serializable a,
    Serializable b) =&gt; [Res](DNA.html#t:Res) -&gt;
    [Spawn](DNA.html#t:Spawn) (Closure
    ([CollectActor](DNA.html#t:CollectActor) a b)) -&gt;
    [DNA](DNA.html#t:DNA) ([Shell](DNA.html#t:Shell)
    ([Grp](DNA.html#t:Grp) a) ([Val](DNA.html#t:Val) b))
-   [startCollectorTree](#v:startCollectorTree) :: Serializable a =&gt;
    [Spawn](DNA.html#t:Spawn) (Closure
    ([CollectActor](DNA.html#t:CollectActor) a a)) -&gt;
    [DNA](DNA.html#t:DNA) ([Shell](DNA.html#t:Shell)
    ([Grp](DNA.html#t:Grp) a) ([Val](DNA.html#t:Val) a))
-   [startCollectorTreeGroup](#v:startCollectorTreeGroup) ::
    Serializable a =&gt; [Res](DNA.html#t:Res) -&gt;
    [Spawn](DNA.html#t:Spawn) (Closure
    ([CollectActor](DNA.html#t:CollectActor) a a)) -&gt;
    [DNA](DNA.html#t:DNA) ([Shell](DNA.html#t:Shell)
    ([Grp](DNA.html#t:Grp) a) ([Grp](DNA.html#t:Grp) a))
-   <span class="keyword">data</span> [Shell](#t:Shell) a b
-   <span class="keyword">data</span> [Val](#t:Val) a
-   <span class="keyword">data</span> [Grp](#t:Grp) a
-   <span class="keyword">data</span> [Scatter](#t:Scatter) a
-   [sendParam](#v:sendParam) :: Serializable a =&gt; a -&gt;
    [Shell](DNA.html#t:Shell) ([Val](DNA.html#t:Val) a) b -&gt;
    [DNA](DNA.html#t:DNA) ()
-   [broadcast](#v:broadcast) :: Serializable a =&gt; a -&gt;
    [Shell](DNA.html#t:Shell) ([Scatter](DNA.html#t:Scatter) a) b -&gt;
    [DNA](DNA.html#t:DNA) ()
-   [distributeWork](#v:distributeWork) :: Serializable b =&gt; a -&gt;
    (Int -&gt; a -&gt; \[b\]) -&gt; [Shell](DNA.html#t:Shell)
    ([Scatter](DNA.html#t:Scatter) b) c -&gt; [DNA](DNA.html#t:DNA) ()
-   [connect](#v:connect) :: (Serializable b, Typeable tag) =&gt;
    [Shell](DNA.html#t:Shell) a (tag b) -&gt; [Shell](DNA.html#t:Shell)
    (tag b) c -&gt; [DNA](DNA.html#t:DNA) ()
-   <span class="keyword">data</span> [FileChan](#t:FileChan) a
-   [createFileChan](#v:createFileChan) ::
    [Location](DNA.html#t:Location) -&gt; String -&gt;
    [DNA](DNA.html#t:DNA) ([FileChan](DNA.html#t:FileChan) a)
-   <span class="keyword">data</span> [Promise](#t:Promise) a
-   [delay](#v:delay) :: Serializable b =&gt;
    [Location](DNA.html#t:Location) -&gt; [Shell](DNA.html#t:Shell) a
    ([Val](DNA.html#t:Val) b) -&gt; [DNA](DNA.html#t:DNA)
    ([Promise](DNA.html#t:Promise) b)
-   [await](#v:await) :: Serializable a =&gt;
    [Promise](DNA.html#t:Promise) a -&gt; [DNA](DNA.html#t:DNA) a
-   <span class="keyword">data</span> [Group](#t:Group) a
-   [delayGroup](#v:delayGroup) :: Serializable b =&gt;
    [Shell](DNA.html#t:Shell) a ([Grp](DNA.html#t:Grp) b) -&gt;
    [DNA](DNA.html#t:DNA) ([Group](DNA.html#t:Group) b)
-   [gather](#v:gather) :: Serializable a =&gt;
    [Group](DNA.html#t:Group) a -&gt; (b -&gt; a -&gt; b) -&gt; b -&gt;
    [DNA](DNA.html#t:DNA) b
-   <span class="keyword">class</span> Monad m =&gt;
    [MonadIO](#t:MonadIO) m <span class="keyword">where</span>
    -   [liftIO](#v:liftIO) :: IO a -&gt; m a
-   [remotable](#v:remotable) :: \[Name\] -&gt; Q \[Dec\]
-   [mkStaticClosure](#v:mkStaticClosure) :: Name -&gt; Q Exp

</div>

<div id="interface">

DNA monad {#g:1}
=========

<div class="top">

<span class="keyword">data</span> DNA a

<div class="doc">

Monad for defining the behaviour of a cluster application. This concerns
resource allocations as well as steering data and control flow.

</div>

<div class="subs instances">

Instances

<div id="section.i:DNA" class="show">

  ----------------------------------- ---
  Monad [DNA](DNA.html#t:DNA)          
  Functor [DNA](DNA.html#t:DNA)        
  Applicative [DNA](DNA.html#t:DNA)    
  ----------------------------------- ---

</div>

</div>

</div>

<div class="top">

dnaRun

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: (RemoteTable -&gt; RemoteTable)   | Cloud haskell's remote tablse        |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA) ()       | DNA program                          |
+--------------------------------------+--------------------------------------+
| -&gt; IO ()                          |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Execute DNA program. First parameter is list of remote tables. Each
invocation of `remotable` generate

    dnaRun (ModuleA.__remoteTable . ModuleB.__remoteTable) program

UNIX startup. If command line parameter '--nprocs=N' is given. Program
will create N processes on same machine and execute program using these
processes as cloud haskell's nodes.

SLURM startup. Jobs of starting processes is handled to SLURM and
processes learn addresses of other processes from environment variables
set by SLURM. No command line parameters is required in this case.

</div>

</div>

<div class="top">

rank :: [DNA](DNA.html#t:DNA) Int

<div class="doc">

Obtains the rank of the current process in its group. Every process in a
group of size *N* has assigned a rank from *0* to *N-1*. Single
processes always have rank *0*.

</div>

</div>

<div class="top">

groupSize :: [DNA](DNA.html#t:DNA) Int

<div class="doc">

Obtains the size of the group that the current process belongs to. For
single processes this is always *1*.

</div>

</div>

<div class="top">

logMessage :: String -&gt; [DNA](DNA.html#t:DNA) ()

<div class="doc">

Outputs a message to the eventlog as well as `stdout`. Useful for
documenting progress.

</div>

</div>

<div class="top">

duration

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: String                            | String for profiling                 |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA) a        | Computation to profile               |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA) a        |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Basic profiling for `DNA` actions. Start and stop time of computation
will be written to the eventlog.

    duration "Some computation" $ do
      ...

</div>

</div>

Kernels {#g:2}
=======

<div class="top">

<span class="keyword">data</span> Kern a

<div class="doc">

Monad for actual calculation code. We expect all significant work of the
cluster application to be encapsulated in this monad. Only way to
perform arbitrary `IO` action is `Kern` monad using `MonadIO` interface:

    kern = do
      liftIO someIoComputation

It's possible to lift pure computations in the `Kern` monad too but all
usual caveats about lazy evaluations apply.

</div>

<div class="subs instances">

Instances

<div id="section.i:Kern" class="show">

  ------------------------------------------------------- ---
  Monad [Kern](DNA.html#t:Kern)                            
  Functor [Kern](DNA.html#t:Kern)                          
  Applicative [Kern](DNA.html#t:Kern)                      
  [MonadIO](DNA.html#t:MonadIO) [Kern](DNA.html#t:Kern)    
  ------------------------------------------------------- ---

</div>

</div>

</div>

<div class="top">

kernel

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: String                            | Kernel name                          |
+--------------------------------------+--------------------------------------+
| -&gt;                                | Kernel performance characteristics   |
| \[[ProfileHint](DNA.html#t:ProfileHi |                                      |
| nt)\]                                |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [Kern](DNA.html#t:Kern) a      | Kernel code                          |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA) a        |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Executes a kernel computation. Computation will be performed in bound
thread. (Bound threads are mapped to same OS thread). Function will
block until computation is done.

    kernel "grid"
      [ floatHint { hintDoubleOps = 100*1000*1000 } ]
      someKernel

</div>

</div>

<div class="top">

unboundKernel

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: String                            | Kernel name                          |
+--------------------------------------+--------------------------------------+
| -&gt;                                | Kernel performance characteristics   |
| \[[ProfileHint](DNA.html#t:ProfileHi |                                      |
| nt)\]                                |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [Kern](DNA.html#t:Kern) a      | Kernel code                          |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA) a        |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

A variant of `kernel` that executes the kernel in an *unbound* thread.
Haskell runtime could migrate unbound haskell threads between OS
threads. This is generally faster, but less safe. Especially profiling
can be unreliable in this mode.

</div>

</div>

<div class="top">

<span class="keyword">data</span> ProfileHint

<div class="doc">

A program annotation providing additional information about how much
work we expect the program to be doing in a certain phase. The purpose
of this hint is that we can set-up measurements to match these numbers
to the program's real performance. Note that the hint must only be a
best-effort estimate. As a rule of thumb, it is better to use a more
conservative estimate, as this will generally result in lower
performance estimates.

Hints could be constructed either using constructors or by smart
constructors: `floatHint`, `memHint`, `ioHint`, `haskellHint` and
`cudaHint`

    floatHint { hintDoubleOps = 100*1000*1000 }

</div>

<div class="subs constructors">

Constructors

FloatHint
Estimate for how many floating point operations the code is executing.
Profiling will use `perf_event` in order to take measurements. Keep in
mind that this has double-counting issues (20%-40% are not uncommon for
SSE or AVX code).

<div class="subs fields">

Fields

hintFloatOps :: !Int
:    

hintDoubleOps :: !Int
:    

<div class="clear">

</div>

</div>

MemHint
Estimate for the amount of data that will have to be read from RAM over
the course of the kernel calculation.

<div class="subs fields">

Fields

hintMemoryReadBytes :: !Int
:    

<div class="clear">

</div>

</div>

IOHint
Estimate for how much data the program is reading or writing from/to
external sources.

<div class="subs fields">

Fields

hintReadBytes :: !Int
:    

hintWriteBytes :: !Int
:    

<div class="clear">

</div>

</div>

HaskellHint
Rough estimate for how much Haskell work we are doing.

<div class="subs fields">

Fields

hintAllocation :: !Int
:    

<div class="clear">

</div>

</div>

CUDAHint
CUDA statistics. The values are hints about how much data transfers we
expect to be targetting the device and the host respectively.

The FLOP hints will only be checked if logging is running in either
`"float-ops"` or `"double-ops"` mode, respectively. Note that this
requires instrumentation, which will reduce overall performance!

<div class="subs fields">

Fields

hintCopyBytesHost :: !Int
:    

hintCopyBytesDevice :: !Int
:    

hintCudaFloatOps :: !Int
:    

hintCudaDoubleOps :: !Int
:    

<div class="clear">

</div>

</div>

</div>

</div>

<div class="top">

floatHint :: [ProfileHint](DNA.html#t:ProfileHint)

<div class="doc">

    floatHint = FloatHint 0 0

</div>

</div>

<div class="top">

memHint :: [ProfileHint](DNA.html#t:ProfileHint)

<div class="doc">

    memHint = MemHint 0

</div>

</div>

<div class="top">

ioHint :: [ProfileHint](DNA.html#t:ProfileHint)

<div class="doc">

    ioHint = IOHint 0 0

</div>

</div>

<div class="top">

haskellHint :: [ProfileHint](DNA.html#t:ProfileHint)

<div class="doc">

    haskellHint = HaskellHint 0

</div>

</div>

<div class="top">

cudaHint :: [ProfileHint](DNA.html#t:ProfileHint)

<div class="doc">

    cudaHint = CUDAHint 0 0 0 0

</div>

</div>

Actors {#g:3}
======

<div class="top">

<span class="keyword">data</span> Actor a b

<div class="doc">

This is the simplest kind of actor. It receives exactly one message of
type `a` and produce a result of type `b`. It could only be constructed
using `actor` function.

</div>

<div class="subs instances">

Instances

<div id="section.i:Actor" class="show">

  ----------------------------------------------------------- ---
  Typeable (\* -&gt; \* -&gt; \*) [Actor](DNA.html#t:Actor)    
  ----------------------------------------------------------- ---

</div>

</div>

</div>

<div class="top">

actor

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: (Serializable a, Serializable b)  |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; (a -&gt; [DNA](DNA.html#t:DNA) | data flow definition                 |
| b)                                   |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [Actor](DNA.html#t:Actor) a b  |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Smart constructor for `Actor`s. As the type signature shows, an `Actor`
is constructed from a function that takes a parameter `a` and returns a
result `b`. The `DNA` monad allows the actor to take further actions,
such as spawning other actors or starting data transfers.

For example following actor adds one to its parameter

    succActor :: Actor Int Int
    succActor = actor $ \i -> return (i+1)

</div>

</div>

<div class="top">

<span class="keyword">data</span> CollectActor a b

<div class="doc">

In contrast to a simple `Actor`, actors of this type can receive a group
of messages. However, it will still produce just a singular message. In
functional programming terms, this actor corresponds to a `fold`, which
reduces an unordered set of messages into an aggregate output value. It
could only be constructed using `collectActor` function.

</div>

<div class="subs instances">

Instances

<div id="section.i:CollectActor" class="show">

  ------------------------------------------------------------------------- ---
  Typeable (\* -&gt; \* -&gt; \*) [CollectActor](DNA.html#t:CollectActor)    
  ------------------------------------------------------------------------- ---

</div>

</div>

</div>

<div class="top">

collectActor

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: (Serializable a, Serializable b,  |                                      |
| Serializable s)                      |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; (s -&gt; a -&gt;               | stepper function                     |
| [Kern](DNA.html#t:Kern) s)           |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [Kern](DNA.html#t:Kern) s      | start value                          |
+--------------------------------------+--------------------------------------+
| -&gt; (s -&gt;                       | termination function                 |
| [Kern](DNA.html#t:Kern) b)           |                                      |
+--------------------------------------+--------------------------------------+
| -&gt;                                |                                      |
| [CollectActor](DNA.html#t:CollectAct |                                      |
| or)                                  |                                      |
| a b                                  |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Just like a `fold`, a `CollectorActor` is defined in terms of an
internal state which gets updated for every message received. To be
precise, the state first gets initialised using a start value, then gets
updated successively using the stepper function. Once all results have
been received, the termination function generates the overall result
value of the actor.

In this example actor sums its parameters. It's very simple actor. In
this case type of accumulator (`s` above) is same as type of resulting
value (`Double`) but this isn't necessary. It also doesn't do any IO.

    sumActor :: CollectorActor Double Double
    sumActor = collectActor
        (\sum a -> return (sum + a))
        (return 0)
        (\sum -> return sum)

</div>

</div>

Spawning {#g:4}
========

<div class="doc">

Actors could be spawned using start\* functions. They spawn new actors
which are executed asynchronously and usually on remote nodes. Nodes for
newly spawned actor(s) are taken from pool of free nodes. If there's not
enough nodes it's runtime error. eval\* functions allows to execute
actor synchronously.

</div>

Eval {#g:5}
----

<div class="top">

eval

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: (Serializable a, Serializable b)  |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; [Actor](DNA.html#t:Actor) a b  | Actor to execute                     |
+--------------------------------------+--------------------------------------+
| -&gt; a                              | Value which is passed to an actor as |
|                                      | parameter                            |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA) b        |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

The simplest form of actor execution: The actor is executed in the same
Cloud Haskell process, with no new processes spawned.

</div>

</div>

<div class="top">

evalClosure

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: (Typeable a, Typeable b)          |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; Closure                        | Actor to execute                     |
| ([Actor](DNA.html#t:Actor) a b)      |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; a                              | Value which is passed to an actor as |
|                                      | parameter                            |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA) b        |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Like `eval`, but uses a `Closure` of the actor code.

</div>

</div>

Spawn parameters {#g:6}
----------------

<div class="top">

<span class="keyword">data</span> Spawn a

<div class="doc">

Monad for accumulating optional parameters for spawning processes. It
exists only to (ab)use do-notation and meant to be used as follows:

    do useLocal
       return $(mkStaticClosure 'actorName)

</div>

<div class="subs instances">

Instances

<div id="section.i:Spawn" class="show">

  --------------------------------------- ---
  Monad [Spawn](DNA.html#t:Spawn)          
  Functor [Spawn](DNA.html#t:Spawn)        
  Applicative [Spawn](DNA.html#t:Spawn)    
  --------------------------------------- ---

</div>

</div>

</div>

<div class="top">

useLocal :: [Spawn](DNA.html#t:Spawn) ()

<div class="doc">

With this parameter new actor will be spawned on same node as parent
actor. In case of group of actors one of newly spawned actors will run
on local node. Otherwise it will be spawned on other node. See
documentation for `Res` for description of interaction of this flag with
resource allocation.

</div>

</div>

<div class="top">

failout :: [Spawn](DNA.html#t:Spawn) ()

<div class="doc">

Spawn the process using the "failout" fault-tolerance model. Only valid
for group of processes (it's ignored for spawning single process
actors). If some actor in group fails group will still continue.

</div>

</div>

<div class="top">

respawnOnFail :: [Spawn](DNA.html#t:Spawn) ()

<div class="doc">

Try to respawn actor in case of crash.

</div>

</div>

<div class="top">

debugFlags :: \[[DebugFlag](DNA.html#t:DebugFlag)\] -&gt;
[Spawn](DNA.html#t:Spawn) ()

<div class="doc">

Set debugging flags. They are mostly useful for debugging DNA itself.

</div>

</div>

<div class="top">

<span class="keyword">data</span> DebugFlag

<div class="doc">

Flags which could be passed to actors for debugging purposes

</div>

<div class="subs constructors">

Constructors

+--------------------------------------+--------------------------------------+
| CrashProbably Double                 | Crash during startup with given      |
|                                      | probability. Not all actors will     |
|                                      | honor that request                   |
+--------------------------------------+--------------------------------------+
| EnableDebugPrint Bool                | Enable debug printing. If parameter  |
|                                      | is true child actors will have debug |
|                                      | printing enabled too.                |
+--------------------------------------+--------------------------------------+

</div>

<div class="subs instances">

Instances

<div id="section.i:DebugFlag" class="show">

  ------------------------------------------------------------------------- ---
  Eq [DebugFlag](DNA.html#t:DebugFlag)                                       
  Show [DebugFlag](DNA.html#t:DebugFlag)                                     
  Generic [DebugFlag](DNA.html#t:DebugFlag)                                  
  Binary [DebugFlag](DNA.html#t:DebugFlag)                                   
  Typeable \* [DebugFlag](DNA.html#t:DebugFlag)                              
  <span class="keyword">type</span> Rep [DebugFlag](DNA.html#t:DebugFlag)    
  ------------------------------------------------------------------------- ---

</div>

</div>

</div>

Resources {#g:7}
---------

<div class="doc">

These data types are used for describing how much resources should be
allocated to nodes and are passed as parameters to start\* functions.

</div>

<div class="top">

<span class="keyword">data</span> Res

<div class="doc">

This describes how many nodes we want to allocate either to a single
actor process or to the group of processes as whole. We can either
request exactly *n* nodes or a fraction of the total pool of free nodes.
If there isn't enough nodes in the pool to satisfy request it will cause
runtime error.

Local node (which could be added using `useLocal`) is added in addition
to this. If in the end 0 nodes will be allocated it will cause runtime
error too.

</div>

<div class="subs constructors">

Constructors

+--------------------------------------+--------------------------------------+
| N Int                                | Fixed number of nodes                |
+--------------------------------------+--------------------------------------+
| Frac Double                          | Fraction of nodes. Should lie in     |
|                                      | *(0,1\]* range.                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="subs instances">

Instances

<div id="section.i:Res" class="show">

  ------------------------------------------------------------- ---
  Show [Res](DNA.html#t:Res)                                     
  Generic [Res](DNA.html#t:Res)                                  
  Binary [Res](DNA.html#t:Res)                                   
  Typeable \* [Res](DNA.html#t:Res)                              
  <span class="keyword">type</span> Rep [Res](DNA.html#t:Res)    
  ------------------------------------------------------------- ---

</div>

</div>

</div>

<div class="top">

<span class="keyword">data</span> ResGroup

<div class="doc">

Describes how to divide allocated nodes between worker processes.

</div>

<div class="subs constructors">

Constructors

+--------------------------------------+--------------------------------------+
| NWorkers Int                         | divide nodes evenly between *n*      |
|                                      | actors.                              |
+--------------------------------------+--------------------------------------+
| NNodes Int                           | Allocate no less that *n* nodes for  |
|                                      | each actors. DSL will try to create  |
|                                      | as many actor as possible under      |
|                                      | given constraint                     |
+--------------------------------------+--------------------------------------+

</div>

<div class="subs instances">

Instances

<div id="section.i:ResGroup" class="show">

  ----------------------------------------------------------------------- ---
  Show [ResGroup](DNA.html#t:ResGroup)                                     
  Generic [ResGroup](DNA.html#t:ResGroup)                                  
  Binary [ResGroup](DNA.html#t:ResGroup)                                   
  Typeable \* [ResGroup](DNA.html#t:ResGroup)                              
  <span class="keyword">type</span> Rep [ResGroup](DNA.html#t:ResGroup)    
  ----------------------------------------------------------------------- ---

</div>

</div>

</div>

<div class="top">

<span class="keyword">data</span> Location

<div class="doc">

Describes where actor should be spawned.

</div>

<div class="subs constructors">

Constructors

+--------------------------------------+--------------------------------------+
| Remote                               | Will be spawned on some other node   |
+--------------------------------------+--------------------------------------+
| Local                                | Will be spawned on the same node     |
+--------------------------------------+--------------------------------------+

</div>

<div class="subs instances">

Instances

<div id="section.i:Location" class="show">

  ----------------------------------------------------------------------- ---
  Eq [Location](DNA.html#t:Location)                                       
  Ord [Location](DNA.html#t:Location)                                      
  Show [Location](DNA.html#t:Location)                                     
  Generic [Location](DNA.html#t:Location)                                  
  Binary [Location](DNA.html#t:Location)                                   
  Typeable \* [Location](DNA.html#t:Location)                              
  <span class="keyword">type</span> Rep [Location](DNA.html#t:Location)    
  ----------------------------------------------------------------------- ---

</div>

</div>

</div>

<div class="top">

availableNodes :: [DNA](DNA.html#t:DNA) Int

<div class="doc">

Returns the number of nodes that are available at the moment for
spawning of remote processes.

</div>

</div>

<div class="top">

waitForResources :: [Shell](DNA.html#t:Shell) a b -&gt;
[DNA](DNA.html#t:DNA) ()

<div class="doc">

Barrier that ensures that all resources associated with the given actor
have been returned to pool and can be re-allocated. It will block until
resources are returned.

N.B. It only ensures that actor released resources. They could be taken
by another start\* function.

</div>

</div>

Function to spawn new actors {#g:8}
----------------------------

<div class="doc">

All functions for starting new actors following same pattern. They take
parameter which describe how many nodes should be allocated to actor(s)
and `Closure` to actor to be spawned. They all return handle to running
actor (see documentation of `Shell` for details).

Here is example of spawning single actor on remote node. To be able to
create `Closure` to execute actor on remote node we need to make it
"remotable". For details of `remotable` semantics refer to
distributed-process documentation,. (This could change in future version
of `distributed-process` when it start use StaticPointers language
extension)

    someActor :: Actor Int Int
    someActor = actor $ \i -> ...

    remotable [ 'someActor ]

Finally we start actor and allocate 3 nodes to it:

    do a <- startActor (N 3) (return $(mkStaticClosure 'someActor))
       ...

</div>

<div class="top">

startActor

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: (Serializable a, Serializable b)  |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; [Res](DNA.html#t:Res)          | How many nodes do we want to         |
|                                      | allocate for actor                   |
+--------------------------------------+--------------------------------------+
| -&gt; [Spawn](DNA.html#t:Spawn)      | Actor to spawn                       |
| (Closure ([Actor](DNA.html#t:Actor)  |                                      |
| a b))                                |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA)          | Handle to spawned actor              |
| ([Shell](DNA.html#t:Shell)           |                                      |
| ([Val](DNA.html#t:Val) a)            |                                      |
| ([Val](DNA.html#t:Val) b))           |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Starts a single actor as a new process, and returns the handle to the
running actor.

</div>

</div>

<div class="top">

startGroup

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: (Serializable a, Serializable b)  |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; [Res](DNA.html#t:Res)          | How many nodes do we want to         |
|                                      | allocate for actor                   |
+--------------------------------------+--------------------------------------+
| -&gt;                                | How to divide nodes between actors   |
| [ResGroup](DNA.html#t:ResGroup)      | in group                             |
+--------------------------------------+--------------------------------------+
| -&gt; [Spawn](DNA.html#t:Spawn)      | Actor to spawn                       |
| (Closure ([Actor](DNA.html#t:Actor)  |                                      |
| a b))                                |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA)          | Handle to spawned actor              |
| ([Shell](DNA.html#t:Shell)           |                                      |
| ([Scatter](DNA.html#t:Scatter) a)    |                                      |
| ([Grp](DNA.html#t:Grp) b))           |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Start a group of actor processes

</div>

</div>

<div class="top">

startCollector

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: (Serializable a, Serializable b)  |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; [Res](DNA.html#t:Res)          | How many nodes do we want to         |
|                                      | allocate for actor                   |
+--------------------------------------+--------------------------------------+
| -&gt; [Spawn](DNA.html#t:Spawn)      | Actor to spawn                       |
| (Closure                             |                                      |
| ([CollectActor](DNA.html#t:CollectAc |                                      |
| tor)                                 |                                      |
| a b))                                |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA)          | Handle to spawned actor              |
| ([Shell](DNA.html#t:Shell)           |                                      |
| ([Grp](DNA.html#t:Grp) a)            |                                      |
| ([Val](DNA.html#t:Val) b))           |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

As `startActor`, but starts a single collector actor.

</div>

</div>

<div class="top">

startCollectorTree

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: Serializable a                    |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; [Spawn](DNA.html#t:Spawn)      | Actor to spawn                       |
| (Closure                             |                                      |
| ([CollectActor](DNA.html#t:CollectAc |                                      |
| tor)                                 |                                      |
| a a))                                |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA)          | Handle to spawned actor              |
| ([Shell](DNA.html#t:Shell)           |                                      |
| ([Grp](DNA.html#t:Grp) a)            |                                      |
| ([Val](DNA.html#t:Val) a))           |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Start a group of collector actor processes. It always require one node.

</div>

</div>

<div class="top">

startCollectorTreeGroup

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: Serializable a                    |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; [Res](DNA.html#t:Res)          | How many nodes do we want to         |
|                                      | allocate for group of actors         |
+--------------------------------------+--------------------------------------+
| -&gt; [Spawn](DNA.html#t:Spawn)      | Actor to spawn                       |
| (Closure                             |                                      |
| ([CollectActor](DNA.html#t:CollectAc |                                      |
| tor)                                 |                                      |
| a a))                                |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA)          | Handle to spawned actor              |
| ([Shell](DNA.html#t:Shell)           |                                      |
| ([Grp](DNA.html#t:Grp) a)            |                                      |
| ([Grp](DNA.html#t:Grp) a))           |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Start a group of collector actor processes. It always require one node
per collector.

</div>

</div>

Shell {#g:9}
-----

<div class="top">

<span class="keyword">data</span> Shell a b

<div class="doc">

Handle of a running actor or group. Note that we treat actors and groups
of actors uniformly here. Shell data type has two type parameters which
describe what kind of data actor receives or produces. For example:

    Shell (InputTag a) (OutputTag b)

Also both input and output types have tags which describe how many
messages data type produces and how this actor could be connected with
others. It means that shell receives message(s) of type a and produce
message(s) of type b. We support tags `Val`, `Grp` and `Scatter`.

</div>

<div class="subs instances">

Instances

<div id="section.i:Shell" class="show">

  ----------------------------------------------------------------------- ---
  Generic ([Shell](DNA.html#t:Shell) a b)                                  
  Binary ([Shell](DNA.html#t:Shell) a b)                                   
  Typeable (\* -&gt; \* -&gt; \*) [Shell](DNA.html#t:Shell)                
  <span class="keyword">type</span> Rep ([Shell](DNA.html#t:Shell) a b)    
  ----------------------------------------------------------------------- ---

</div>

</div>

</div>

<div class="top">

<span class="keyword">data</span> Val a

<div class="doc">

The actor receives/produces a single value, respectively.

</div>

<div class="subs instances">

Instances

<div id="section.i:Val" class="show">

  ---------------------------------------------- ---
  Typeable (\* -&gt; \*) [Val](DNA.html#t:Val)    
  ---------------------------------------------- ---

</div>

</div>

</div>

<div class="top">

<span class="keyword">data</span> Grp a

<div class="doc">

The actor receives/produces an unordered group of values.

</div>

<div class="subs instances">

Instances

<div id="section.i:Grp" class="show">

  ---------------------------------------------- ---
  Typeable (\* -&gt; \*) [Grp](DNA.html#t:Grp)    
  ---------------------------------------------- ---

</div>

</div>

</div>

<div class="top">

<span class="keyword">data</span> Scatter a

<div class="doc">

Only appears as an input tag. It means that we may want to scatter
values to a set of running actors.

</div>

<div class="subs instances">

Instances

<div id="section.i:Scatter" class="show">

  ------------------------------------------------------ ---
  Typeable (\* -&gt; \*) [Scatter](DNA.html#t:Scatter)    
  ------------------------------------------------------ ---

</div>

</div>

</div>

Connecting actors {#g:10}
=================

<div class="doc">

Each actor must be connected to exactly one destination and consequently
could only receive input from a single source. Trying to connect an
actor twice will result in a runtime error.

</div>

<div class="top">

sendParam

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: Serializable a                    |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; a                              | Parameter to send                    |
+--------------------------------------+--------------------------------------+
| -&gt; [Shell](DNA.html#t:Shell)      | Actor to send parameter to           |
| ([Val](DNA.html#t:Val) a) b          |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA) ()       |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Send a value to an actor.

</div>

</div>

<div class="top">

broadcast

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: Serializable a                    |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; a                              | Parameter to send                    |
+--------------------------------------+--------------------------------------+
| -&gt; [Shell](DNA.html#t:Shell)      | Group of actors to send parameter to |
| ([Scatter](DNA.html#t:Scatter) a) b  |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA) ()       |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Send same value to all actors in group.

</div>

</div>

<div class="top">

distributeWork

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: Serializable b                    |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; a                              | Parameter we want to send            |
+--------------------------------------+--------------------------------------+
| -&gt; (Int -&gt; a -&gt; \[b\])      | Function which distribute work       |
|                                      | between actors. First parameter is   |
|                                      | length of list to produce. It must   |
|                                      | generate list of required length.    |
+--------------------------------------+--------------------------------------+
| -&gt; [Shell](DNA.html#t:Shell)      | Group of actors to send parameter to |
| ([Scatter](DNA.html#t:Scatter) b) c  |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA) ()       |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Distribute work between group of actors. `distributeWork a f` will send
values produced by function `f` to each actor in group. Computation is
performed locally.

</div>

</div>

<div class="top">

connect

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: (Serializable b, Typeable tag)    |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; [Shell](DNA.html#t:Shell) a    | Actor which produce message(s)       |
| (tag b)                              |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [Shell](DNA.html#t:Shell) (tag | Actor which receives message(s)      |
| b) c                                 |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA) ()       |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Connect output of one actor to input of another actor.

</div>

</div>

<div class="top">

<span class="keyword">data</span> FileChan a

<div class="subs instances">

Instances

<div id="section.i:FileChan" class="show">

  --------------------------------------------------------------------------- ---
  Show ([FileChan](DNA.html#t:FileChan) a)                                     
  Generic ([FileChan](DNA.html#t:FileChan) a)                                  
  Binary ([FileChan](DNA.html#t:FileChan) a)                                   
  Typeable (\* -&gt; \*) [FileChan](DNA.html#t:FileChan)                       
  <span class="keyword">type</span> Rep ([FileChan](DNA.html#t:FileChan) a)    
  --------------------------------------------------------------------------- ---

</div>

</div>

</div>

<div class="top">

createFileChan :: [Location](DNA.html#t:Location) -&gt; String -&gt;
[DNA](DNA.html#t:DNA) ([FileChan](DNA.html#t:FileChan) a)

<div class="doc">

Allocates a new file channel for sharing data between actors.

</div>

</div>

Promises {#g:11}
========

<div class="top">

<span class="keyword">data</span> Promise a

<div class="doc">

Result of an actor's computation. It could be generated by `delay` and
actual value extracted by `await`

    do ...
       p <- delay someActor
       ...
       a <- await p

</div>

</div>

<div class="top">

delay

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: Serializable b                    |                                      |
+--------------------------------------+--------------------------------------+
| =&gt;                                |                                      |
| [Location](DNA.html#t:Location)      |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [Shell](DNA.html#t:Shell) a    | Actor to obtain promise from.        |
| ([Val](DNA.html#t:Val) b)            |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA)          |                                      |
| ([Promise](DNA.html#t:Promise) b)    |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Obtains a promise from a shell. This amounts to connecting the actor.

</div>

</div>

<div class="top">

await

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: Serializable a                    |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; [Promise](DNA.html#t:Promise)  | Promise to extract value from        |
| a                                    |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA) a        |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Extract value from `Promise`, will block until value arrives

</div>

</div>

<div class="top">

<span class="keyword">data</span> Group a

<div class="doc">

Like `Promise`, but stands for the a group of results, as generated by
an actor group. It could be used in likewise manner. In example below
values produced by group of actors `grp` are summed in call to `gather`.

    do ...
       p <- delayGroup grp
       ...
       a <- gather p (+) 0

</div>

</div>

<div class="top">

delayGroup

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: Serializable b                    |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; [Shell](DNA.html#t:Shell) a    | Actor to obtain promise from         |
| ([Grp](DNA.html#t:Grp) b)            |                                      |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA)          |                                      |
| ([Group](DNA.html#t:Group) b)        |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Like `delay`, but for a `Grp` of actors. Consequently, we produce a
promise `Group`.

</div>

</div>

<div class="top">

gather

<div class="subs arguments">

Arguments

+--------------------------------------+--------------------------------------+
| :: Serializable a                    |                                      |
+--------------------------------------+--------------------------------------+
| =&gt; [Group](DNA.html#t:Group) a    | Promise to use.                      |
+--------------------------------------+--------------------------------------+
| -&gt; (b -&gt; a -&gt; b)            | Stepper function (called for each    |
|                                      | message)                             |
+--------------------------------------+--------------------------------------+
| -&gt; b                              | Initial value                        |
+--------------------------------------+--------------------------------------+
| -&gt; [DNA](DNA.html#t:DNA) b        |                                      |
+--------------------------------------+--------------------------------------+

</div>

<div class="doc">

Obtains results from a group of actors by folding over the results. It
behaves like `CollectActor` but all functions are evaluated locally. It
will block until all messages are collected.

</div>

</div>

Reexports {#g:12}
=========

<div class="top">

<span class="keyword">class</span> Monad m =&gt; MonadIO m <span
class="keyword">where</span>

<div class="subs methods">

Methods

liftIO :: IO a -&gt; m a

</div>

<div class="subs instances">

Instances

<div id="section.i:MonadIO" class="show">

  ------------------------------------------------------------------------------------------------ ---
  [MonadIO](DNA.html#t:MonadIO) IO                                                                  
  [MonadIO](DNA.html#t:MonadIO) Process                                                             
  [MonadIO](DNA.html#t:MonadIO) NC                                                                  
  [MonadIO](DNA.html#t:MonadIO) [Kern](DNA.html#t:Kern)                                             
  [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (MaybeT m)                    
  [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (ListT m)                     
  [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (IdentityT m)                 
  [MonadIO](DNA.html#t:MonadIO) (MxAgent s)                                                         
  [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (StateT s m)                  
  (Error e, [MonadIO](DNA.html#t:MonadIO) m) =&gt; [MonadIO](DNA.html#t:MonadIO) (ErrorT e m)       
  (Monoid w, [MonadIO](DNA.html#t:MonadIO) m) =&gt; [MonadIO](DNA.html#t:MonadIO) (WriterT w m)     
  (Monoid w, [MonadIO](DNA.html#t:MonadIO) m) =&gt; [MonadIO](DNA.html#t:MonadIO) (WriterT w m)     
  [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (StateT s m)                  
  [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (ReaderT r m)                 
  [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (ExceptT e m)                 
  [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (ContT r m)                   
  [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (ProgramT instr m)            
  (Monoid w, [MonadIO](DNA.html#t:MonadIO) m) =&gt; [MonadIO](DNA.html#t:MonadIO) (RWST r w s m)    
  (Monoid w, [MonadIO](DNA.html#t:MonadIO) m) =&gt; [MonadIO](DNA.html#t:MonadIO) (RWST r w s m)    
  ------------------------------------------------------------------------------------------------ ---

</div>

</div>

</div>

<div class="top">

remotable :: \[Name\] -&gt; Q \[Dec\]

</div>

<div class="top">

mkStaticClosure :: Name -&gt; Q Exp

</div>

</div>

</div>

<div id="footer">

Produced by [Haddock](http://www.haskell.org/haddock/) version 2.14.3

</div>
