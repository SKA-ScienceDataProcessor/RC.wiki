DNA is a data flow DSL aimed at expressing data movement and initiation of
 computational kernels for numerical calculations. We use the &quot;actor/channel&quot;
 paradigm, which allows for a descriptive approach that separates definition
 from execution strategy. Our target is data intensive high performance computing
 applications that employ hierarchical cluster scheduling techniques. Furthermore,
 we provide infrastructure for detailed profiling and high availability, allowing
 recovery for certain types of failures.

DNA is presently implemented as an embedded monadic DSL on top of the 
 well-established distributed programming framework &quot;Cloud Haskell&quot;.
 This document describes the structure of the language at a high level,
 followed by detailed specifications and use cases for the introduced
 primitives. We will give examples at several points.

### High level structure


DNA programs are composed of actors and channels. DNA provides means for
 defining an abstract data flow graph using programming language primitives.

Actors are executed concurrently, don't share state and can only communicate
 using a restricted message passing scheme.

Every actor can receive either one or many inputs of the same type and produce
 either one or multiple outputs. This depends on the type of the actor: For example,
 a single `Actor` will only ever accept one input parameter and produce one
 result. On the other hand, a group of `Actor`s will produce an unordered set of
 values of same type. Finally, a `CollectActor` receives a group of values
 while producing a single result. In general, actors have no knowledge where
 their input parameters come from or where result will be sent, these connections
 will be made from the outside.

Actors are spawned hierarchically, so every actor but the first will be created
 by a parent actor. Communication is forced to flow along these hierarchies:
 Both inputs and results can only be sent to and received from either the parent
 actor or sibling actors on the same level.

Furthermore, DNA offers the possibility to spawn <em>groups</em> of actors. Every actor
 in a group will run the same code, but using different input parameters. To
 distinguish actors in a group, they get assigned ranks from  <em>0</em> to <em>N-1</em>.
 Conceptually,  a group of actors is treated as single actor which runs on
 several execution elements simultaneously.

To illustrate this, here is example of distributed dot product. We assume that
 `ddpComputeVector`, `ddpReadVector` and `splitSlice` are already defined:



````
-- Calculate dot product of slice of full vector
ddpProductSlice = actor $ \(fullSlice) -&gt; duration &quot;vector slice&quot; $ do
   -- Calculate offsets
   slices &lt;- scatterSlice &lt;$&gt; groupSize
   slice  &lt;- (slices !!)  &lt;$&gt; rank
   -- First we need to generate files on tmpfs
   fname &lt;- duration &quot;generate&quot; $ eval ddpGenerateVector n
   -- Start local processes
   shellVA &lt;- startActor (N 0) $ useLocal &gt;&gt; return $(mkStaticClosure 'ddpComputeVector)
   shellVB &lt;- startActor (N 0) $ useLocal &gt;&gt; return $(mkStaticClosure 'ddpReadVector)
   -- Connect actors
   sendParam slice              shellVA
   sendParam (fname, Slice 0 n) shellVB
   futVA &lt;- delay Local shellVA
   futVB &lt;- delay Local shellVB
   -- Await results
   va &lt;- duration &quot;receive compute&quot; $ await futVA
   vb &lt;- duration &quot;receive read&quot;    $ await futVB
   -- Clean up, compute sum
   kernel &quot;compute sum&quot; [FloatHint 0 (2 * fromIntegral n)] $
     return (S.sum $ S.zipWith (*) va vb :: Double)

-- Calculate dot product of full vector
ddpDotProduct :: Actor Int64 Double
ddpDotProduct = actor $ \size -&gt; do
    -- Chunk &amp; send out
    shell &lt;- startGroup (Frac 1) (NNodes 1) $ do
        useLocal
        return $(mkStaticClosure 'ddpProductSlice)
    broadcast (Slice 0 size) shell
    -- Collect results
    partials &lt;- delayGroup shell
    duration &quot;collecting vectors&quot; $ gather partials (+) 0

main :: IO ()
main = dnaRun (...) $
  liftIO . print =&lt;&lt;  eval ddpDotProduct (400*1000*1000)
````

This generates an actor tree of the following shape:



````
        ddpDotProduct
              |
       ddpProductSlice
       /             \
ddpComputeVector  ddpReadVector

````

Here `ddpDotProduct` is a single actor, which takes exactly one
 parameter `size` and produces exactly the sum as its output. On the
 other hand, `ddpProductSlice` is an actor group, which sums up a
 portion of the full dot-product. Each actor in group spawns two
 child actors: `ddpComputeVector` and `ddpReadVector` are two child
 actors, which for our example are supposed to generate or read the
 requested vector slice from the hard desk, respectively.

### Scheduling data flow programs for execution.


Scheduling, spawning and generation of the runtime data flow graph are handled
 separately. The starting point for scheduling is the cluster architecture
 descriptor, which describes the resources available to the program.

For DNA, we are using the following simple algorithm: First a
 control actor starts the program. It's actor which passed to
 `runDna` as parameter. This actor will be assigned exclusively all
 resources available to the program, which it can then in turn
 allocate to it spawn child actors. When a child actor finishes
 execution (either normally or abnormally), its resources are
 returned to parent actor's resource pool and can be reused.

### High Availability


We must account for the fact that every actor could fail at any point. This could
 not only happen because of hardware failures, but also due to programming errors.
 In order to maintain the liveness of the data flow network, we must detect such
 failures, no matter the concrete reason. In the worst case, our only choice is to
 simply terminate all child processes and propagate the error to actors which depend
 on the failed actor. This approach is obviously problematic for achieving
 fault tolerance since we always have a single point of failure.

To improve stability, we need to make use of special cases. For
 example, let us assume that a single actor instance in large group
 fails. Then in some case it makes sense to simply ignore the
 failure and discard the partial result. This is the &quot;failout&quot;
 model. To use these semantics in the DNA program, all we need to do
 is to specify `failout` when spawning the actor with
 `startGroup`. To make use of failout example above should be changed to:



````
    ...
    shell &lt;- startGroup (Frac 1) (NNodes 1) $ do
        useLocal
        failout
        return $(mkStaticClosure 'ddpProductSlice)
    ...
````

Another important recovery technique is restarting failed
 processes. This obviously loses the current state of the restarted
 process, so any accumulated data is lost. In the current design, we
 only support this approach for `CollectActor`s. Similarly only
 change to program is addition of `respawnOnFail` to parameters of
 actors.

### Profiling


For maintaing a robust system performance, we track
 the performance of all actors and channels. This should allow us
 to assess exactly how performance is shaped by not only scheduling
 and resource allocation, but also performance of individual software
 and hardware components. For example, we might decide
 to change the scheduling with the goal of eliminating idle times,
 optimise kernels better or decide to run a kernel on more suitable
 computation hardware were available.

However, in order to facilitate making informed decisions about such changes,
 it is not only important to collect raw performance numbers such as
 time spent or memory consumed. For understanding the performance of
 the whole system we need to put our measurements into context. This
 means that we should associate them from the ground up with the
 data flow structure of the program.

Our approach is therefore to implement profiling as an integral
 service of the DNA runtime. The generated profile will automatically
 track the overall performance of the system, capturing timings of all
 involved actors and channels. Furthermore, wherever possible the data
 flow program should contribute extra information about its activity,
 such as number of floating point operations expected or
 amount of raw data transferred. In the end, we will use the key
 performance metrics derived from these values in order to visualise the
 whole system performance in a way that will hopefully allow for
 painless optimisation of the whole system.

<h1 id="g:1">DNA monad</h1><div class="top"><p class="src"><span class="keyword">data</span> DNA a</p>Monad for defining the behaviour of a cluster application. This
 concerns resource allocations as well as steering data and control
 flow.

<div class="subs instances"><p id="control.i:DNA" class="caption collapser" onclick="toggleSection('i:DNA')">Instances</p><div id="section.i:DNA" class="show"><table><tr><td class="src">Monad DNA</td><td class="doc empty"> </td></tr><tr><td class="src">Functor DNA</td><td class="doc empty"> </td></tr><tr><td class="src">Applicative DNA</td><td class="doc empty"> </td></tr></table></div></div></div><div class="top"><p class="src">dnaRun</p><div class="subs arguments"><table><tr><td class="src">:: (RemoteTable -&gt; RemoteTable)</td><td class="doc">Cloud haskell's remote tablse

</td></tr><tr><td class="src">-&gt; DNA ()</td><td class="doc">DNA program

</td></tr><tr><td class="src">-&gt; IO ()</td><td class="doc empty"> </td></tr></table></div>Execute DNA program. First parameter is list of remote tables. Each
 invocation of `remotable` generate `__remoteTable` top level
 identifier with type `RemoteTable -&gt; RemoteTable`. All such remote
 tables must composed using `.` and passed to `dnaRun` as in
 following example:



````
dnaRun (ModuleA.__remoteTable . ModuleB.__remoteTable) program
````

UNIX startup. If command line parameter '--nprocs=N' is
 given. Program will create N processes on same machine and execute
 program using these processes as cloud haskell's nodes.

SLURM startup. Jobs of starting processes is handled to SLURM and
 processes learn addresses of other processes from environment
 variables set by SLURM. No command line parameters is required in
 this case.

</div><h2 id="g:2">Groups of actors</h2>Actor could run in groups. These groups are treated as single
 logical actor. Each actor in group is assigned rank from <em>0</em>
 to <em>N-1</em> where <em>N</em> is group size. For uniformity single
 actors are treated as members of group of size 1. Both group
 size and rank could be accessed using `rank` and `groupSize`

<div class="top"><p class="src">rank :: DNA Int</p>Obtains the rank of the current process in its group. Every
 process in a group of size <em>N</em> has assigned a rank from <em>0</em> to
 <em>N-1</em>. Single processes always have rank <em>0</em>. It should be used as
 follows:



````
do ...
   n &lt;- rank
   ...
````

</div><div class="top"><p class="src">groupSize :: DNA Int</p>Obtains the size of the group that the current process belongs
 to. For single processes this is always <em>1</em>. It should be used as
 follows:



````
do ...
   n &lt;- groupSize
   ...
````

</div><h2 id="g:3">Logging and profiling</h2>DNA programs write logs in GHC's eventlog format for
 recording execution progress and performance monitoring. Logs
 are written in following locations:
 `~/_dna/logs/PID-u/{N}/program-name.eventlog` if program
 was started using UNIX startup or
 `~/_dna/logs/SLURM_JOB_ID-s/{N}/program-name.eventlog`
 if it was started by SLURM (see `runDna` for detail of
 starting DNA program). They're stored in GHC's eventlog
 format.

<div class="top"><p class="src">logMessage :: String -&gt; DNA ()</p>Outputs a message to the eventlog as well as `stdout`. Useful for
 documenting progress and providing debugging information.

For example, we could have an actor log the amount of resource it
 has available:



````
do avail &lt;- availableNodes
   logMessage $ &quot;Actor is running on &quot; ++ show (avail+1) ++ &quot; nodes.&quot;
````

It will produce eventlog output similar to this



````
713150762: cap 0: MSG [pid=pid://localhost:40000:0:10] Actor is running on 8 node
````

</div><div class="top"><p class="src">duration</p><div class="subs arguments"><table><tr><td class="src">:: String</td><td class="doc">Computation name for profiling

</td></tr><tr><td class="src">-&gt; DNA a</td><td class="doc">`DNA` code to profile

</td></tr><tr><td class="src">-&gt; DNA a</td><td class="doc empty"> </td></tr></table></div>Basic profiling for `DNA` actions. Works basically the same way
 as `kernel`, but without the specialised profiling
 support. Instead, the profiling report will only contain the wall
 clock time the contained `DNA` action took.

For example, in the DNA example we used `duration` to profile how
 long a `Promise` was `await`ed:



````
   va &lt;- duration &quot;receive compute&quot; $ await futVA
````

It will result in eventlog output similar to:



````
941813583: cap 0: START [pid=pid://localhost:40000:0:12] receive compute
...
945372376: cap 0: END [pid=pid://localhost:40000:0:12] receive compute
````

</div><h1 id="g:4">Kernels</h1><div class="top"><p class="src"><span class="keyword">data</span> Kern a</p>Monad for actual calculation code. We expect all significant
 work of the cluster application to be encapsulated in this
 monad. In fact, the only way to perform arbitrary `IO` actions from
 `DNA` is to use `kernel` or `unboundKernel` and then `liftIO` the
 desired code:



````
  kernel &quot;do IO&quot; $ liftIO $ do
    someIoComputation
````

Pure computations should be lifted into the `Kern` monad as well
 whenever they are likely to require a significant amount of
 computation. However care needs to be taken that no thunks escape
 due to lazy evaluation. Ideally, the result should be fully
 evaluated:



````
  kernel &quot;pure computation&quot; $ do
    let pure = pureCode
    return $! pure `using` rdeepseq
````

<div class="subs instances"><p id="control.i:Kern" class="caption collapser" onclick="toggleSection('i:Kern')">Instances</p><div id="section.i:Kern" class="show"><table><tr><td class="src">Monad Kern</td><td class="doc empty"> </td></tr><tr><td class="src">Functor Kern</td><td class="doc empty"> </td></tr><tr><td class="src">Applicative Kern</td><td class="doc empty"> </td></tr><tr><td class="src">MonadIO Kern</td><td class="doc empty"> </td></tr></table></div></div></div><div class="top"><p class="src">kernel</p><div class="subs arguments"><table><tr><td class="src">:: String</td><td class="doc">Kernel name. This name will be used in
 profile analysis to refer to profiling data
 collected about the contained code.

</td></tr><tr><td class="src">-&gt; [ProfileHint]</td><td class="doc">Kernel performance characteristics. This
 will prompt the framework to track
 specialised performance metrics, allowing
 in-depth analysis later.

</td></tr><tr><td class="src">-&gt; Kern a</td><td class="doc">Th kernel code to execute.

</td></tr><tr><td class="src">-&gt; DNA a</td><td class="doc empty"> </td></tr></table></div>Executes a kernel computation. The computation will be bound to
 an operating system thread by default (see also `unboundKernel`).
 The function will block until computation is done. Profile hints
 can be used to request profiling where desired.

For example, we could define `ddpReadVector` as used in the DNA
 example as follows:



````
 ddpReadVector = actor $ \(fname, Slice off n) -&gt;
   kernel &quot;read vector&quot; [iOHint{hintReadBytes = fromIntegral (n * 8)}] $
     liftIO $ readData n off fname
````

This &quot;actor&quot; reads a certain slice of a file from the disk, which
 is implemented using a &quot;kernel&quot; calling the `readData` `IO`
 action. As with most kernels, this could potentially become a
 bottleneck, therefore we supply DNA with a meaningful name (`read
 vector`) as well as a hint about how much I/O activity we
 expect. This will prompt the profiling framework to gather evidence
 about the actual I/O activity so we can compare it with our
 expectations.

</div><div class="top"><p class="src">unboundKernel</p><div class="subs arguments"><table><tr><td class="src">:: String</td><td class="doc">Kernel name

</td></tr><tr><td class="src">-&gt; [ProfileHint]</td><td class="doc">Kernel performance characteristics

</td></tr><tr><td class="src">-&gt; Kern a</td><td class="doc">Kernel code

</td></tr><tr><td class="src">-&gt; DNA a</td><td class="doc empty"> </td></tr></table></div>A variant of `kernel` that executes the kernel in an <em>unbound</em>
 thread. Haskell runtime could migrate unbound haskell threads
 between OS threads. This is generally faster, but less
 safe. Especially profiling can be unreliable in this mode.

The most likely use for this is cheap kernels that are unlikely to
 run for a significant time. For example, we could use an unbound
 kernel for cleaning up data:



````
   unboundKernel &quot;delete vector&quot; [] $
     liftIO $ removeFile fname
````

Here we know that `removeFile` is safe to be called from unbound
 kernels, and likely cheap enough that allocating a full operating
 system thread can be considered overkill.

</div><div class="top"><p class="src"><span class="keyword">data</span> ProfileHint</p>A program annotation providing additional information about how
 much work we expect the program to be doing in a certain phase. The
 purpose of this hint is that we can set-up measurements to match
 these numbers to the program's real performance.  Note that the
 hint must only be a best-effort estimate. As a rule of thumb, it is
 better to use a more conservative estimate, as this will generally
 result in lower performance estimates. These hints are passed to
 `kernel` or `unboundKernel`.

Hints should preferably be constructed using the default
 constructors: `floatHint`, `memHint`, `ioHint`, `haskellHint` and
 `cudaHint`. See their definitions for examples.

<div class="subs constructors"><table><tr><td class="src">FloatHint</td><td class="doc">Estimate for how many floating point operations the code is
 executing. Profiling will use `perf_event` in order to take
 measurements. Keep in mind that this has double-counting
 issues (20%-40% are not uncommon for SSE or AVX code).

</td></tr><tr><td colspan="2"><div class="subs fields"><dl><dt class="src">hintFloatOps :: !Int</dt><dd class="doc empty"> </dd><dt class="src">hintDoubleOps :: !Int</dt><dd class="doc empty"> </dd></dl><div class="clear"></div></div></td></tr><tr><td class="src">MemHint</td><td class="doc">Estimate for the amount of data that will have to be read
 from RAM over the course of the kernel calculation.

</td></tr><tr><td colspan="2"><div class="subs fields"><dl><dt class="src">hintMemoryReadBytes :: !Int</dt><dd class="doc empty"> </dd></dl><div class="clear"></div></div></td></tr><tr><td class="src">IOHint</td><td class="doc">Estimate for how much data the program is reading or
 writing from/to external sources.

</td></tr><tr><td colspan="2"><div class="subs fields"><dl><dt class="src">hintReadBytes :: !Int</dt><dd class="doc empty"> </dd><dt class="src">hintWriteBytes :: !Int</dt><dd class="doc empty"> </dd></dl><div class="clear"></div></div></td></tr><tr><td class="src">HaskellHint</td><td class="doc">Rough estimate for how much Haskell work we are doing

</td></tr><tr><td colspan="2"><div class="subs fields"><dl><dt class="src">hintAllocation :: !Int</dt><dd class="doc empty"> </dd></dl><div class="clear"></div></div></td></tr><tr><td class="src">CUDAHint</td><td class="doc">CUDA statistics. The values are hints about how much data
 transfers we expect to be targetting the device and the host
 respectively.

The FLOP hints will only be checked if logging is running in
 either `&quot;float-ops&quot;` or `&quot;double-ops&quot;` mode,
 respectively. Note that this requires instrumentation, which
 will reduce overall performance!

</td></tr><tr><td colspan="2"><div class="subs fields"><dl><dt class="src">hintCopyBytesHost :: !Int</dt><dd class="doc empty"> </dd><dt class="src">hintCopyBytesDevice :: !Int</dt><dd class="doc empty"> </dd><dt class="src">hintCudaFloatOps :: !Int</dt><dd class="doc empty"> </dd><dt class="src">hintCudaDoubleOps :: !Int</dt><dd class="doc empty"> </dd></dl><div class="clear"></div></div></td></tr></table></div></div><div class="top"><p class="src">floatHint :: ProfileHint</p>Default constructor for `FloatHint` with hint 0 for all
 metrics. Can be used for requesting FLOP profiling. Hints can be
 added by overwriting fields values.

For example, we can use this `ProfileHint` to declare the amount of
 floating point operations involved in computing a sum:



````
   kernel &quot;compute sum&quot; [floatHint{hintDoubleOps = fromIntegral (2*n)} ] $
     return $ (S.sum $ S.zipWith (*) va vb :: Double)
````

</div><div class="top"><p class="src">memHint :: ProfileHint</p>Default constructor for `MemHint` with hint 0 for all
 metrics. Can be used for requesting memory bandwidth profiling.
 Hints can be added by overwriting field values.

This could be used to track the bandwidth involved in copying a
 large buffer:



````
   let size = Vec.length in * sizeOf (Vec.head in)
   kernel &quot;copy buffer&quot; [memHint{hintMemoryReadBytes=size}] $ liftIO $
     VecMut.copy in out
````

</div><div class="top"><p class="src">ioHint :: ProfileHint</p>Default constructor for `IOHint` with hint 0 for all
 metrics. Can be used for requesting I/O bandwidth profiling. Hints
 can be added by overwriting field values.

This can be used to document the amount of data that we expect to
 read from a hard drive:



````
   kernel &quot;read vector&quot; [iOHint{hintReadBytes = fromIntegral (n * 8)}] $
     liftIO $ readData n off fname
````

</div><div class="top"><p class="src">haskellHint :: ProfileHint</p>Default constructor for `IOHint` with hint 0 for all
 metrics. Can be used for requesting Haskell allocation
 profiling. Hints can be added by overwriting field values.

Useful for tracking the amount of allocation Haskell does in a
 certain computation. This can often be a good indicator for whether
 it has been compiled in an efficient way.



````
 unboundKernel &quot;generate vector&quot; [HaskellHint (fromIntegral $ n * 8)] $
   liftIO $ withFileChan out &quot;data&quot; WriteMode $ \h -&gt;
     BS.hPut h $ runPut $
       replicateM_ (fromIntegral n) $ putFloat64le 0.1
````

For example, this `HaskellHint` specifies that Haskell is allowed
 to only heap-allocate one `Double`-object per value written.

</div><div class="top"><p class="src">cudaHint :: ProfileHint</p>Default constructor for `CUDAHint` with hint 0 for all
 metrics. Can be used for requesting Haskell allocation
 profiling. Hints can be added by overwriting field values.

For instance, we could wrap an `accelerate` computation as follows:



````
     let size = S.length va
     kernel &quot;accelerate dot product&quot; [cudaHint{hintCudaDoubleOps=size*2}] $ liftIO $ do
       let sh = S.length va
           va' = A.fromVectors (A.Z A.:. size) ((), va) :: A.Vector Double
           vb' = A.fromVectors (A.Z A.:. size) ((), vb) :: A.Vector Double
        return $ head $ A.toList $ CUDA.run $
          A.fold (+) 0 $ A.zipWith (*) (A.use va') (A.use vb')
````

</div><h1 id="g:5">Actors</h1><div class="top"><p class="src"><span class="keyword">data</span> Actor a b</p>This is the simplest kind of actor. It receives exactly one
 message of type `a` and produce a result of type `b`. It could only
 be constructed using `actor` function.

<div class="subs instances"><p id="control.i:Actor" class="caption collapser" onclick="toggleSection('i:Actor')">Instances</p><div id="section.i:Actor" class="show"><table><tr><td class="src">Typeable (* -&gt; * -&gt; *) Actor</td><td class="doc empty"> </td></tr></table></div></div></div><div class="top"><p class="src">actor</p><div class="subs arguments"><table><tr><td class="src">:: (Serializable a, Serializable b)</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; (a -&gt; DNA b)</td><td class="doc">data flow definition

</td></tr><tr><td class="src">-&gt; Actor a b</td><td class="doc empty"> </td></tr></table></div>Smart constructor for `Actor`s. As the type signature shows, an
 `Actor` is constructed from a function that takes a parameter `a`
 and returns a result `b`. The `DNA` monad allows the actor to take
 further actions, such as spawning other actors or starting data
 transfers.

For example following actor adds one to its parameter



````
succActor :: Actor Int Int
succActor = actor $ \i -&gt; return (i+1)
````

</div><div class="top"><p class="src"><span class="keyword">data</span> CollectActor a b</p>In contrast to a simple `Actor`, actors of this type can receive
   a group of messages. However, it will still produce just a
   singular message. In functional programming terms, this actor
   corresponds to a `fold`, which reduces an unordered set of
   messages into an aggregate output value. It could only be
   constructed using `collectActor` function.

<div class="subs instances"><p id="control.i:CollectActor" class="caption collapser" onclick="toggleSection('i:CollectActor')">Instances</p><div id="section.i:CollectActor" class="show"><table><tr><td class="src">Typeable (* -&gt; * -&gt; *) CollectActor</td><td class="doc empty"> </td></tr></table></div></div></div><div class="top"><p class="src">collectActor</p><div class="subs arguments"><table><tr><td class="src">:: (Serializable a, Serializable b, Serializable s)</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; (s -&gt; a -&gt; Kern s)</td><td class="doc">stepper function

</td></tr><tr><td class="src">-&gt; Kern s</td><td class="doc">start value

</td></tr><tr><td class="src">-&gt; (s -&gt; Kern b)</td><td class="doc">termination function

</td></tr><tr><td class="src">-&gt; CollectActor a b</td><td class="doc empty"> </td></tr></table></div>Just like a `fold`, a `CollectorActor` is defined in terms of an
 internal state which gets updated for every message received. To be
 precise, the state first gets initialised using a start value, then
 gets updated successively using the stepper function. Once all
 results have been received, the termination function generates the
 overall result value of the actor.

In this example actor sums its parameters. It's very simple
 actor. In this case type of accumulator (`s` above) is same as type
 of resulting value (`Double`) but this isn't necessary. It also
 doesn't do any IO.



````
sumActor :: CollectorActor Double Double
sumActor = collectActor
    (\sum a -&gt; return (sum + a))
    (return 0)
    (\sum -&gt; return sum)
````

</div><h1 id="g:6">Spawning</h1>Actors could be spawned using start* functions. They spawn
 new actors which are executed asynchronously and usually on
 remote nodes. Nodes for newly spawned actor(s) are taken from
 pool of free nodes. If there's not enough nodes it's runtime
 error. eval* functions allows to execute actor synchronously. 

<h2 id="g:7">Eval</h2><div class="top"><p class="src">eval</p><div class="subs arguments"><table><tr><td class="src">:: (Serializable a, Serializable b)</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; Actor a b</td><td class="doc">Actor to execute

</td></tr><tr><td class="src">-&gt; a</td><td class="doc">Value which is passed to an actor as parameter

</td></tr><tr><td class="src">-&gt; DNA b</td><td class="doc empty"> </td></tr></table></div>If one don't want to create new actor it's possible to execute
 simple `Actor` inside current actor. For example:



````
do ...
   b &lt;- eval someActor 42
   ...
````

</div><div class="top"><p class="src">evalClosure</p><div class="subs arguments"><table><tr><td class="src">:: (Typeable a, Typeable b)</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; Closure (Actor a b)</td><td class="doc">Actor to execute

</td></tr><tr><td class="src">-&gt; a</td><td class="doc">Value which is passed to an actor as parameter

</td></tr><tr><td class="src">-&gt; DNA b</td><td class="doc empty"> </td></tr></table></div>Like `eval`, but uses a `Closure` of the actor code.

</div><h2 id="g:8">Spawn parameters</h2><div class="top"><p class="src"><span class="keyword">data</span> Spawn a</p>Monad for accumulating optional parameters for spawning
 processes. It exists only to (ab)use do-notation and meant to be
 used as follows:



````
do useLocal
   return $(mkStaticClosure 'actorName)
````

<div class="subs instances"><p id="control.i:Spawn" class="caption collapser" onclick="toggleSection('i:Spawn')">Instances</p><div id="section.i:Spawn" class="show"><table><tr><td class="src">Monad Spawn</td><td class="doc empty"> </td></tr><tr><td class="src">Functor Spawn</td><td class="doc empty"> </td></tr><tr><td class="src">Applicative Spawn</td><td class="doc empty"> </td></tr></table></div></div></div><div class="top"><p class="src">useLocal :: Spawn ()</p>With this parameter new actor will be spawned on same node as
 parent actor. In case of group of actors one of newly spawned
 actors will run on local node. Otherwise it will be spawned on
 other node. See documentation for `Res` for description of
 interaction of this flag with resource allocation.

</div><div class="top"><p class="src">failout :: Spawn ()</p>Spawn the process using the &quot;failout&quot; fault-tolerance model. Only
 valid for group of processes (it's ignored for spawning single
 process actors). If some actor in group fails group will still
 continue.

</div><div class="top"><p class="src">respawnOnFail :: Spawn ()</p>Try to respawn actor in case of crash.

</div><div class="top"><p class="src">debugFlags :: [DebugFlag] -&gt; Spawn ()</p>Set debugging flags. They are mostly useful for debugging DNA itself.

</div><div class="top"><p class="src"><span class="keyword">data</span> DebugFlag</p>Flags which could be passed to actors for debugging purposes

<div class="subs constructors"><table><tr><td class="src">CrashProbably Double</td><td class="doc">Crash during startup with given probability. Not all actors
   will honor that request

</td></tr><tr><td class="src">EnableDebugPrint Bool</td><td class="doc">Enable debug printing. If parameter is true child actors
   will have debug printing enabled too.

</td></tr></table></div><div class="subs instances"><p id="control.i:DebugFlag" class="caption collapser" onclick="toggleSection('i:DebugFlag')">Instances</p><div id="section.i:DebugFlag" class="show"><table><tr><td class="src">Eq DebugFlag</td><td class="doc empty"> </td></tr><tr><td class="src">Show DebugFlag</td><td class="doc empty"> </td></tr><tr><td class="src">Generic DebugFlag</td><td class="doc empty"> </td></tr><tr><td class="src">Binary DebugFlag</td><td class="doc empty"> </td></tr><tr><td class="src">Typeable * DebugFlag</td><td class="doc empty"> </td></tr><tr><td class="src"><span class="keyword">type</span> Rep DebugFlag</td><td class="doc empty"> </td></tr></table></div></div></div><h2 id="g:9">Resources</h2>These data types are used for describing how much resources
 should be allocated to nodes and are passed as parameters to
 start* functions.

<div class="top"><p class="src"><span class="keyword">data</span> Res</p>This describes how many nodes we want to allocate either to a
 single actor process or to the group of processes as whole. We can
 either request exactly <em>n</em> nodes or a fraction of the total pool of
 free nodes. If there isn't enough nodes in the pool to satisfy
 request it will cause runtime error.

For example `N 4` requests exactly for nodes. And `Frac 0.5`
 requests half of all currently available nodes.

Local node (which could be added using `useLocal`) is added in
 addition to this. If in the end 0 nodes will be allocated it will
 cause runtime error.

<div class="subs constructors"><table><tr><td class="src">N Int</td><td class="doc">Fixed number of nodes

</td></tr><tr><td class="src">Frac Double</td><td class="doc">Fraction of nodes. Should lie in <em>(0,1]</em> range.

</td></tr></table></div><div class="subs instances"><p id="control.i:Res" class="caption collapser" onclick="toggleSection('i:Res')">Instances</p><div id="section.i:Res" class="show"><table><tr><td class="src">Show Res</td><td class="doc empty"> </td></tr><tr><td class="src">Generic Res</td><td class="doc empty"> </td></tr><tr><td class="src">Binary Res</td><td class="doc empty"> </td></tr><tr><td class="src">Typeable * Res</td><td class="doc empty"> </td></tr><tr><td class="src"><span class="keyword">type</span> Rep Res</td><td class="doc empty"> </td></tr></table></div></div></div><div class="top"><p class="src"><span class="keyword">data</span> ResGroup</p>Describes how to divide allocated nodes between worker
 processes.

<div class="subs constructors"><table><tr><td class="src">NWorkers Int</td><td class="doc">divide nodes evenly between <em>n</em> actors.

</td></tr><tr><td class="src">NNodes Int</td><td class="doc">Allocate no less that <em>n</em> nodes for each actors. DSL will
 try to create as many actor as possible under given
 constraint

</td></tr></table></div><div class="subs instances"><p id="control.i:ResGroup" class="caption collapser" onclick="toggleSection('i:ResGroup')">Instances</p><div id="section.i:ResGroup" class="show"><table><tr><td class="src">Show ResGroup</td><td class="doc empty"> </td></tr><tr><td class="src">Generic ResGroup</td><td class="doc empty"> </td></tr><tr><td class="src">Binary ResGroup</td><td class="doc empty"> </td></tr><tr><td class="src">Typeable * ResGroup</td><td class="doc empty"> </td></tr><tr><td class="src"><span class="keyword">type</span> Rep ResGroup</td><td class="doc empty"> </td></tr></table></div></div></div><div class="top"><p class="src"><span class="keyword">data</span> Location</p>Describes whether some entity should be local to node or could be
 possibly on remote node.

<div class="subs constructors"><table><tr><td class="src">Remote</td><td class="doc empty"> </td></tr><tr><td class="src">Local</td><td class="doc empty"> </td></tr></table></div><div class="subs instances"><p id="control.i:Location" class="caption collapser" onclick="toggleSection('i:Location')">Instances</p><div id="section.i:Location" class="show"><table><tr><td class="src">Eq Location</td><td class="doc empty"> </td></tr><tr><td class="src">Ord Location</td><td class="doc empty"> </td></tr><tr><td class="src">Show Location</td><td class="doc empty"> </td></tr><tr><td class="src">Generic Location</td><td class="doc empty"> </td></tr><tr><td class="src">Binary Location</td><td class="doc empty"> </td></tr><tr><td class="src">Typeable * Location</td><td class="doc empty"> </td></tr><tr><td class="src"><span class="keyword">type</span> Rep Location</td><td class="doc empty"> </td></tr></table></div></div></div><div class="top"><p class="src">availableNodes :: DNA Int</p>Returns the number of nodes that are available at the moment for spawning
 of remote processes.

</div><div class="top"><p class="src">waitForResources ::  Shell a b -&gt; DNA ()</p>Barrier that ensures that all resources associated with the given
 actor have been returned to pool and can be re-allocated. It will
 block until resources are returned. 



````
do a &lt;- startActor ...
   ...
   waitForResources a
````

After `waitForResources a` it's guaranteed that resources allocated
 to actor `a` have been returned.

N.B. It only ensures that actor released resources. They could be
 taken by another start* function.

</div><h2 id="g:10">Function to spawn new actors</h2>All functions for starting new actors following same
 pattern. They take parameter which describe how many nodes
 should be allocated to actor(s) and `Closure` to actor to be
 spawned. They all return handle to running actor (see
 documentation of `Shell` for details).

Here is example of spawning single actor on remote node. To
 be able to create `Closure` to execute actor on remote node
 we need to make it &quot;remotable&quot;. For details of `remotable`
 semantics refer to distributed-process documentation,. (This
 could change in future version of `distributed-process` when
 it start use StaticPointers language extension)



````
someActor :: Actor Int Int
someActor = actor $ \i -&gt; ...

remotable [ 'someActor ]
````

Finally we start actor and allocate 3 nodes to it:



````
do a &lt;- startActor (N 3) (return $(mkStaticClosure 'someActor))
   ...
````

In next example we start group of actors, use half of
 available nodes and local node in addition to that. These
 nodes will be evenly divided between 4 actors:



````
do a &lt;- startGroup (Frac 0.5) (NWorkers 4) $ do
          useLocal
          return $(mkStaticClosure 'someActor)
   ...
````

All other start* functions share same pattern and could be
 used in similar manner.

<div class="top"><p class="src">startActor</p><div class="subs arguments"><table><tr><td class="src">:: (Serializable a, Serializable b)</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; Res</td><td class="doc">How many nodes do we want to allocate for actor

</td></tr><tr><td class="src">-&gt; Spawn (Closure (Actor a b))</td><td class="doc">Actor to spawn

</td></tr><tr><td class="src">-&gt; DNA (Shell (Val a) (Val b))</td><td class="doc">Handle to spawned actor

</td></tr></table></div>Starts a single actor as a new process, and returns the handle to
 the running actor. Spawned actor will receive single message and
 produce single result as described by `Val` type tags.

</div><div class="top"><p class="src">startGroup</p><div class="subs arguments"><table><tr><td class="src">:: (Serializable a, Serializable b)</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; Res</td><td class="doc">How many nodes do we want to allocate for actor

</td></tr><tr><td class="src">-&gt; ResGroup</td><td class="doc">How to divide nodes between actors in group

</td></tr><tr><td class="src">-&gt; Spawn (Closure (Actor a b))</td><td class="doc">Actor to spawn

</td></tr><tr><td class="src">-&gt; DNA (Shell (Scatter a) (Grp b))</td><td class="doc">Handle to spawned actor

</td></tr></table></div>Start a group of actor processes. They receive set of values
 which could be sent to them using `broadcast` or `distributeWork`
 and produce group of values as result.

</div><div class="top"><p class="src">startCollector</p><div class="subs arguments"><table><tr><td class="src">:: (Serializable a, Serializable b)</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; Res</td><td class="doc">How many nodes do we want to allocate for actor

</td></tr><tr><td class="src">-&gt; Spawn (Closure (CollectActor a b))</td><td class="doc">Actor to spawn

</td></tr><tr><td class="src">-&gt; DNA (Shell (Grp a) (Val b))</td><td class="doc">Handle to spawned actor

</td></tr></table></div>As `startActor`, but starts collector actor. It receives groups
 of messages from group of actors and produces single result.

</div><div class="top"><p class="src">startCollectorTree</p><div class="subs arguments"><table><tr><td class="src">:: Serializable a</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; Spawn (Closure (CollectActor a a))</td><td class="doc">Actor to spawn

</td></tr><tr><td class="src">-&gt; DNA (Shell (Grp a) (Val a))</td><td class="doc">Handle to spawned actor

</td></tr></table></div>Start a group of collector actor processes. It always require one
 node.

</div><div class="top"><p class="src">startCollectorTreeGroup</p><div class="subs arguments"><table><tr><td class="src">:: Serializable a</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; Res</td><td class="doc">How many nodes do we want to allocate for group of actors

</td></tr><tr><td class="src">-&gt; Spawn (Closure (CollectActor a a))</td><td class="doc">Actor to spawn

</td></tr><tr><td class="src">-&gt; DNA (Shell (Grp a) (Grp a))</td><td class="doc">Handle to spawned actor

</td></tr></table></div>Start a group of collector actor processes to collect data in
 tree-like fashion. They collect data from group of actors and
 divide it between themselves. So if we have 12 worker actors in a
 group and 3 actor in group of collectors collector with rank 0 will
 collect results from workers with rank 0..3 etc. Collectors will
 produce 3 result which in turn should be aggregated by another
 collector.

</div><h2 id="g:11">Shell</h2><div class="top"><p class="src"><span class="keyword">data</span> Shell a b</p>Handle of a running actor or group. Note that we treat actors and
 groups of actors uniformly here. Shell data type has two type
 parameters which describe what kind of data actor receives or
 produces. For example:



````
Shell (InputTag a) (OutputTag b)
````

Also both input and output types have tags which describe how many
 messages data type produces and how this actor could be connected
 with others. It means that shell receives message(s) of type a and
 produce message(s) of type b. We support tags `Val`, `Grp` and
 `Scatter`.

<div class="subs instances"><p id="control.i:Shell" class="caption collapser" onclick="toggleSection('i:Shell')">Instances</p><div id="section.i:Shell" class="show"><table><tr><td class="src">Generic (Shell a b)</td><td class="doc empty"> </td></tr><tr><td class="src">Binary (Shell a b)</td><td class="doc empty"> </td></tr><tr><td class="src">Typeable (* -&gt; * -&gt; *) Shell</td><td class="doc empty"> </td></tr><tr><td class="src"><span class="keyword">type</span> Rep (Shell a b)</td><td class="doc empty"> </td></tr></table></div></div></div><div class="top"><p class="src"><span class="keyword">data</span> Val a</p>The actor receives/produces a single value, respectively.

<div class="subs instances"><p id="control.i:Val" class="caption collapser" onclick="toggleSection('i:Val')">Instances</p><div id="section.i:Val" class="show"><table><tr><td class="src">Typeable (* -&gt; *) Val</td><td class="doc empty"> </td></tr></table></div></div></div><div class="top"><p class="src"><span class="keyword">data</span> Grp a</p>The actor receives/produces an unordered group of values.

<div class="subs instances"><p id="control.i:Grp" class="caption collapser" onclick="toggleSection('i:Grp')">Instances</p><div id="section.i:Grp" class="show"><table><tr><td class="src">Typeable (* -&gt; *) Grp</td><td class="doc empty"> </td></tr></table></div></div></div><div class="top"><p class="src"><span class="keyword">data</span> Scatter a</p>Only appears as an input tag. It means that we may want to
 scatter values to a set of running actors.

<div class="subs instances"><p id="control.i:Scatter" class="caption collapser" onclick="toggleSection('i:Scatter')">Instances</p><div id="section.i:Scatter" class="show"><table><tr><td class="src">Typeable (* -&gt; *) Scatter</td><td class="doc empty"> </td></tr></table></div></div></div><h1 id="g:12">Connecting actors</h1>Each actor must be connected to exactly one destination and
 consequently could only receive input from a single
 source. Trying to connect an actor twice will result in a
 runtime error. Functions `sendParam`, `broadcast`,
 `distributeWork`, `connect`, `delay`, and `delayGroup` count
 to this.

<div class="top"><p class="src">sendParam</p><div class="subs arguments"><table><tr><td class="src">:: Serializable a</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; a</td><td class="doc">Parameter to send

</td></tr><tr><td class="src">-&gt; Shell (Val a) b</td><td class="doc">Actor to send parameter to

</td></tr><tr><td class="src">-&gt; DNA ()</td><td class="doc empty"> </td></tr></table></div>Send input parameter to an actor. Calling this function twice
 will result in runtime error. 



````
do ...
   a &lt;- startActor (N 1) (return $(mkStaticClosure 'someActor))
   sendParam 100
   ...
````

</div><div class="top"><p class="src">broadcast</p><div class="subs arguments"><table><tr><td class="src">:: Serializable a</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; a</td><td class="doc">Parameter to send

</td></tr><tr><td class="src">-&gt; Shell (Scatter a) b</td><td class="doc">Group of actors to send parameter to

</td></tr><tr><td class="src">-&gt; DNA ()</td><td class="doc empty"> </td></tr></table></div>Send same value to all actors in group. Essentially same as
 `sendParam` but works for group of actors.



````
do ...
   a &lt;- startGroup (Frac 0.5) (NNodes 1) (return $(mkStaticClosure 'someActor))
   broadcast 100
   ...
````

</div><div class="top"><p class="src">distributeWork</p><div class="subs arguments"><table><tr><td class="src">:: Serializable b</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; a</td><td class="doc">Parameter we want to send

</td></tr><tr><td class="src">-&gt; (Int -&gt; a -&gt; [b])</td><td class="doc">Function which distribute work between actors. First
 parameter is length of list to produce. It must generate
 list of required length. 

</td></tr><tr><td class="src">-&gt; Shell (Scatter b) c</td><td class="doc">Group of actors to send parameter to

</td></tr><tr><td class="src">-&gt; DNA ()</td><td class="doc empty"> </td></tr></table></div>Distribute work between group of actors. `distributeWork a f`
 will send values produced by function `f` to each actor in
 group. Computation is performed locally.

</div><div class="top"><p class="src">connect</p><div class="subs arguments"><table><tr><td class="src">:: (Serializable b, Typeable tag)</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; Shell a (tag b)</td><td class="doc">Actor which produce message(s)

</td></tr><tr><td class="src">-&gt; Shell (tag b) c</td><td class="doc">Actor which receives message(s)

</td></tr><tr><td class="src">-&gt; DNA ()</td><td class="doc empty"> </td></tr></table></div>Connect output of one actor to input of another actor. In example we connect
 output of group of actors to collect actor.



````
do ...
   a &lt;- startGroupN (N 10) (NNodes 1) (return $(mkStaticClosure 'worker))
   c &lt;- startCollector (N 1) (return $(mkStaticClosure 'collector))
   connect a c
   ...
````

</div><h2 id="g:13">File channels.</h2><div class="top"><p class="src"><span class="keyword">data</span> FileChan a</p>File channel for communication between actors. It uses file
 system to store data and it's assumed that different actors have
 access to same file. It could be either placed on network FS or all
 actors are running on same computer.

<div class="subs instances"><p id="control.i:FileChan" class="caption collapser" onclick="toggleSection('i:FileChan')">Instances</p><div id="section.i:FileChan" class="show"><table><tr><td class="src">Show (FileChan a)</td><td class="doc empty"> </td></tr><tr><td class="src">Generic (FileChan a)</td><td class="doc empty"> </td></tr><tr><td class="src">Binary (FileChan a)</td><td class="doc empty"> </td></tr><tr><td class="src">Typeable (* -&gt; *) FileChan</td><td class="doc empty"> </td></tr><tr><td class="src"><span class="keyword">type</span> Rep (FileChan a)</td><td class="doc empty"> </td></tr></table></div></div></div><div class="top"><p class="src">createFileChan</p><div class="subs arguments"><table><tr><td class="src">:: Location</td><td class="doc">If `Local` will try to create channel in
   `/ramdisks` or `/tmp` if possible.

</td></tr><tr><td class="src">-&gt; String</td><td class="doc">Channel name

</td></tr><tr><td class="src">-&gt; DNA (FileChan a)</td><td class="doc empty"> </td></tr></table></div>Allocates a new file channel for sharing data between actors.

</div><h1 id="g:14">Promises</h1><div class="top"><p class="src"><span class="keyword">data</span> Promise a</p>Result of an actor's computation. It could be generated by
 `delay` and actual value extracted by `await`



````
do ...
   p &lt;- delay someActor
   ...
   a &lt;- await p
````

</div><div class="top"><p class="src">delay</p><div class="subs arguments"><table><tr><td class="src">:: Serializable b</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; Location</td><td class="doc empty"> </td></tr><tr><td class="src">-&gt; Shell a (Val b)</td><td class="doc">Actor to obtain promise from.

</td></tr><tr><td class="src">-&gt; DNA (Promise b)</td><td class="doc empty"> </td></tr></table></div>Obtains a promise from a shell. This amounts to connecting the
 actor.

</div><div class="top"><p class="src">await</p><div class="subs arguments"><table><tr><td class="src">:: Serializable a</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; Promise a</td><td class="doc">Promise to extract value from

</td></tr><tr><td class="src">-&gt; DNA a</td><td class="doc empty"> </td></tr></table></div>Extract value from `Promise`, will block until value arrives

</div><div class="top"><p class="src"><span class="keyword">data</span> Group a</p>Like `Promise`, but stands for the a group of results, as
 generated by an actor group. It could be used in likewise
 manner. In example below values produced by group of actors `grp`
 are summed in call to `gather`.



````
do ...
   p &lt;- delayGroup grp
   ...
   a &lt;- gather p (+) 0
````

</div><div class="top"><p class="src">delayGroup</p><div class="subs arguments"><table><tr><td class="src">:: Serializable b</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; Shell a (Grp b)</td><td class="doc">Actor to obtain promise from

</td></tr><tr><td class="src">-&gt; DNA (Group b)</td><td class="doc empty"> </td></tr></table></div>Like `delay`, but for a `Grp` of actors. Consequently, we produce
 a promise `Group`.

</div><div class="top"><p class="src">gather</p><div class="subs arguments"><table><tr><td class="src">:: Serializable a</td><td class="doc empty"> </td></tr><tr><td class="src">=&gt; Group a</td><td class="doc">Promise to use.

</td></tr><tr><td class="src">-&gt; (b -&gt; a -&gt; b)</td><td class="doc">Stepper function (called for each message)

</td></tr><tr><td class="src">-&gt; b</td><td class="doc">Initial value

</td></tr><tr><td class="src">-&gt; DNA b</td><td class="doc empty"> </td></tr></table></div>Obtains results from a group of actors by folding over the
 results. It behaves like `CollectActor` but all functions are
 evaluated locally. It will block until all messages are collected.

</div><h1 id="g:15">Reexports</h1><div class="top"><p class="src"><span class="keyword">class</span> Monad m =&gt; MonadIO m <span class="keyword">where</span></p><div class="subs methods"><p class="src">liftIO ::  IO a -&gt; m a</p></div><div class="subs instances"><p id="control.i:MonadIO" class="caption collapser" onclick="toggleSection('i:MonadIO')">Instances</p><div id="section.i:MonadIO" class="show"><table><tr><td class="src">MonadIO IO</td><td class="doc empty"> </td></tr><tr><td class="src">MonadIO Process</td><td class="doc empty"> </td></tr><tr><td class="src">MonadIO NC</td><td class="doc empty"> </td></tr><tr><td class="src">MonadIO Kern</td><td class="doc empty"> </td></tr><tr><td class="src">MonadIO m =&gt; MonadIO (MaybeT m)</td><td class="doc empty"> </td></tr><tr><td class="src">MonadIO m =&gt; MonadIO (ListT m)</td><td class="doc empty"> </td></tr><tr><td class="src">MonadIO m =&gt; MonadIO (IdentityT m)</td><td class="doc empty"> </td></tr><tr><td class="src">MonadIO (MxAgent s)</td><td class="doc empty"> </td></tr><tr><td class="src">MonadIO m =&gt; MonadIO (StateT s m)</td><td class="doc empty"> </td></tr><tr><td class="src">(Error e, MonadIO m) =&gt; MonadIO (ErrorT e m)</td><td class="doc empty"> </td></tr><tr><td class="src">(Monoid w, MonadIO m) =&gt; MonadIO (WriterT w m)</td><td class="doc empty"> </td></tr><tr><td class="src">(Monoid w, MonadIO m) =&gt; MonadIO (WriterT w m)</td><td class="doc empty"> </td></tr><tr><td class="src">MonadIO m =&gt; MonadIO (StateT s m)</td><td class="doc empty"> </td></tr><tr><td class="src">MonadIO m =&gt; MonadIO (ReaderT r m)</td><td class="doc empty"> </td></tr><tr><td class="src">MonadIO m =&gt; MonadIO (ExceptT e m)</td><td class="doc empty"> </td></tr><tr><td class="src">MonadIO m =&gt; MonadIO (ContT r m)</td><td class="doc empty"> </td></tr><tr><td class="src">MonadIO m =&gt; MonadIO (ProgramT instr m)</td><td class="doc empty"> </td></tr><tr><td class="src">(Monoid w, MonadIO m) =&gt; MonadIO (RWST r w s m)</td><td class="doc empty"> </td></tr><tr><td class="src">(Monoid w, MonadIO m) =&gt; MonadIO (RWST r w s m)</td><td class="doc empty"> </td></tr></table></div></div></div><div class="top"><p class="src">remotable :: [Name] -&gt; Q [Dec]</p></div><div class="top"><p class="src">mkStaticClosure :: Name -&gt; Q Exp</p></div>