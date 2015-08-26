-   [Contents](index.html)
-   [Index](doc-index.html)

dna-ms4-0.1: DSL constructions for radio astronomy imaging with a focus on data movement and optimization

|              |             |
|--------------|-------------|
| Safe Haskell | None        |
| Language     | Haskell2010 |

DNA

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

Description
--

DNA programs are composed of actors and channels. DNA provides means for defining an abstract data flow graph using programming language primitives.

Actors are executed concurrently, don't share state and can only communicate using a restricted message passing scheme.

Every actor can receive either one or many inputs of the same type and produce either one or multiple outputs. This depends on the type of the actor: For example, a single `Actor` will only ever accept one input parameter and produce one result. On the other hand, a group of `Actor`s will produce an unordered set of values of same type. Finally, a `CollectActor` receives a group of values while producing a single result. In general, actors have no knowledge where their input parameters come from or where result will be sent, these connections will be made from the outside.

Actors are spawned hierarchically, so every actor but the first will be created by a parent actor. Communication is forced to flow along these hierarchies: Both inputs and results can only be sent to and received from either the parent actor or sibling actors on the same level.

Furthermore, DNA offers the possibility to spawn *groups* of actors. Every actor in a group will run the same code, but using different input parameters. To distinguish actors in a group, they get assigned ranks from *0* to *N-1*. Conceptually, a group of actors is treated as single actor which runs on several execution elements simultaneously.

To illustrate this, here is example of distributed dot product. We assume that `ddpComputeVector`, `ddpReadVector` and `splitSlice` are already defined:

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

Here `ddpDotProduct` is a single actor, which takes exactly one parameter `size` and produces exactly the sum as its output. On the other hand, `ddpProductSlice` is an actor group, which sums up a portion of the full dot-product. Each actor in group spawns two child actors: `ddpComputeVector` and `ddpReadVector` are two child actors, which for our example are supposed to generate or read the requested vector slice from the hard desk, respectively.

### Scheduling data flow programs for execution.

Scheduling, spawning and generation of the runtime data flow graph are handled separately. The starting point for scheduling is the cluster architecture descriptor, which describes the resources available to the program.

For DNA, we are using the following simple algorithm: First a control actor starts the program. It's actor which passed to `runDna` as parameter. This actor will be assigned exclusively all resources available to the program, which it can then in turn allocate to it spawn child actors. When a child actor finishes execution (either normally or abnormally), its resources are returned to parent actor's resource pool and can be reused.

### High Availability

We must account for the fact that every actor could fail at any point. This could not only happen because of hardware failures, but also due to programming errors. In order to maintain the liveness of the data flow network, we must detect such failures, no matter the concrete reason. In the worst case, our only choice is to simply terminate all child processes and propagate the error to actors which depend on the failed actor. This approach is obviously problematic for achieving fault tolerance since we always have a single point of failure.

To improve stability, we need to make use of special cases. For example, let us assume that a single actor instance in large group fails. Then in some case it makes sense to simply ignore the failure and discard the partial result. This is the "failout" model. To use these semantics in the DNA program, all we need to do is to specify `failout` when spawning the actor with `startGroup`. To make use of failout example above should be changed to:

        ...
        shell <- startGroup (Frac 1) (NNodes 1) $ do
            useLocal
            failout
            return $(mkStaticClosure 'ddpProductSlice)
        ...

Another important recovery technique is restarting failed processes. This obviously loses the current state of the restarted process, so any accumulated data is lost. In the current design, we only support this approach for `CollectActor`s. Similarly only change to program is addition of `respawnOnFail` to parameters of actors.

### Logging

DNA programs write logs to directory `~/_dna/logs/PID-u/{N}/program-name.eventlog` if it was started using UNIX startup or `~/_dna/logs/SLURM_JOB_ID-s/{N}/program-name.eventlog` if it was started by SLURM (see `runDna` for detail of starting DNA program). They're stored in GHC's eventlog format.

### Profiling

For maintaing a robust system performance, we track the performance of all actors and channels. This should allow us to assess exactly how performance is shaped by not only scheduling and resource allocation, but also performance of individual software and hardware components. For example, we might decide to change the scheduling with the goal of eliminating idle times, optimise kernels better or decide to run a kernel on more suitable computation hardware were available.

However, in order to facilitate making informed decisions about such changes, it is not only important to collect raw performance numbers such as time spent or memory consumed. For understanding the performance of the whole system we need to put our measurements into context. This means that we should associate them from the ground up with the data flow structure of the program.

Our approach is therefore to implement profiling as an integral service of the DNA runtime. The generated profile will automatically track the overall performance of the system, capturing timings of all involved actors and channels. Furthermore, wherever possible the data flow program should contribute extra information about its activity, such as number of floating point operations expected or amount of raw data transferred. In the end, we will use the key performance metrics derived from these values in order to visualise the whole system performance in a way that will hopefully allow for painless optimisation of the whole system.

DNA monad
=========

<span class="keyword">data</span> DNA a

Monad for defining the behaviour of a cluster application. This concerns resource allocations as well as steering data and control flow.

Instances

|                                                                                                                                                      |     |
|------------------------------------------------------------------------------------------------------------------------------------------------------|-----|
| [Monad](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Control-Monad.html#t:Monad) [DNA](DNA.html#t:DNA)                   |     |
| [Functor](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Control-Monad.html#t:Functor) [DNA](DNA.html#t:DNA)               |     |
| [Applicative](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Control-Applicative.html#t:Applicative) [DNA](DNA.html#t:DNA) |     |

dnaRun

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: (RemoteTable -&gt; RemoteTable)</td>
<td align="left"><p>Cloud haskell's remote tablse</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> ()</td>
<td align="left"><p>DNA program</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/System-IO.html#t:IO">IO</a> ()</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

Execute DNA program. First parameter is list of remote tables. Each invocation of `remotable` generate

    dnaRun (ModuleA.__remoteTable . ModuleB.__remoteTable) program

UNIX startup. If command line parameter '--nprocs=N' is given. Program will create N processes on same machine and execute program using these processes as cloud haskell's nodes.

SLURM startup. Jobs of starting processes is handled to SLURM and processes learn addresses of other processes from environment variables set by SLURM. No command line parameters is required in this case.

rank :: [DNA](DNA.html#t:DNA) [Int](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int)

Obtains the rank of the current process in its group. Every process in a group of size *N* has assigned a rank from *0* to *N-1*. Single processes always have rank *0*.

groupSize :: [DNA](DNA.html#t:DNA) [Int](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int)

Obtains the size of the group that the current process belongs to. For single processes this is always *1*.

logMessage :: [String](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-String.html#t:String) -&gt; [DNA](DNA.html#t:DNA) ()

Outputs a message to the eventlog as well as `stdout`. Useful for documenting progress.

duration

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: <a href="file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-String.html#t:String">String</a></td>
<td align="left"><p>String for profiling</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> a</td>
<td align="left"><p>Computation to profile</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> a</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

Basic profiling for `DNA` actions. Start and stop time of computation will be written to the eventlog.

    duration "Some computation" $ do
      ...

Kernels
=======

<span class="keyword">data</span> Kern a

Monad for actual calculation code. We expect all significant work of the cluster application to be encapsulated in this monad. Only way to perform arbitrary `IO` action is `Kern` monad using `MonadIO` interface:

    kern = do
      liftIO someIoComputation

It's possible to lift pure computations in the `Kern` monad too but all usual caveats about lazy evaluations apply.

Instances

|                                                                                                                                                        |     |
|--------------------------------------------------------------------------------------------------------------------------------------------------------|-----|
| [Monad](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Control-Monad.html#t:Monad) [Kern](DNA.html#t:Kern)                   |     |
| [Functor](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Control-Monad.html#t:Functor) [Kern](DNA.html#t:Kern)               |     |
| [Applicative](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Control-Applicative.html#t:Applicative) [Kern](DNA.html#t:Kern) |     |
| [MonadIO](DNA.html#t:MonadIO) [Kern](DNA.html#t:Kern)                                                                                                  |     |

kernel

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: <a href="file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-String.html#t:String">String</a></td>
<td align="left"><p>Kernel name</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; [<a href="DNA.html#t:ProfileHint">ProfileHint</a>]</td>
<td align="left"><p>Kernel performance characteristics</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:Kern">Kern</a> a</td>
<td align="left"><p>Kernel code</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> a</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

Executes a kernel computation. Computation will be performed in bound thread. (Bound threads are mapped to same OS thread). Function will block until computation is done.

    kernel "grid"
      [ floatHint { hintDoubleOps = 100*1000*1000 } ]
      someKernel

unboundKernel

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: <a href="file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-String.html#t:String">String</a></td>
<td align="left"><p>Kernel name</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; [<a href="DNA.html#t:ProfileHint">ProfileHint</a>]</td>
<td align="left"><p>Kernel performance characteristics</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:Kern">Kern</a> a</td>
<td align="left"><p>Kernel code</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> a</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

A variant of `kernel` that executes the kernel in an *unbound* thread. Haskell runtime could migrate unbound haskell threads between OS threads. This is generally faster, but less safe. Especially profiling can be unreliable in this mode.

<span class="keyword">data</span> ProfileHint

A program annotation providing additional information about how much work we expect the program to be doing in a certain phase. The purpose of this hint is that we can set-up measurements to match these numbers to the program's real performance. Note that the hint must only be a best-effort estimate. As a rule of thumb, it is better to use a more conservative estimate, as this will generally result in lower performance estimates.

Hints could be constructed either using constructors or by smart constructors: `floatHint`, `memHint`, `ioHint`, `haskellHint` and `cudaHint`

    floatHint { hintDoubleOps = 100*1000*1000 }

Constructors

FloatHint
Estimate for how many floating point operations the code is executing. Profiling will use `perf_event` in order to take measurements. Keep in mind that this has double-counting issues (20%-40% are not uncommon for SSE or AVX code).

Fields

hintFloatOps :: ![Int](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int)  
 

hintDoubleOps :: ![Int](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int)  
 

MemHint
Estimate for the amount of data that will have to be read from RAM over the course of the kernel calculation.

Fields

hintMemoryReadBytes :: ![Int](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int)  
 

IOHint
Estimate for how much data the program is reading or writing from/to external sources.

Fields

hintReadBytes :: ![Int](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int)  
 

hintWriteBytes :: ![Int](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int)  
 

HaskellHint
Rough estimate for how much Haskell work we are doing.

Fields

hintAllocation :: ![Int](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int)  
 

CUDAHint
CUDA statistics. The values are hints about how much data transfers we expect to be targetting the device and the host respectively.

The FLOP hints will only be checked if logging is running in either `"float-ops"` or `"double-ops"` mode, respectively. Note that this requires instrumentation, which will reduce overall performance!

Fields

hintCopyBytesHost :: ![Int](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int)  
 

hintCopyBytesDevice :: ![Int](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int)  
 

hintCudaFloatOps :: ![Int](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int)  
 

hintCudaDoubleOps :: ![Int](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int)  
 

floatHint :: [ProfileHint](DNA.html#t:ProfileHint)

    floatHint = FloatHint 0 0

memHint :: [ProfileHint](DNA.html#t:ProfileHint)

    memHint = MemHint 0

ioHint :: [ProfileHint](DNA.html#t:ProfileHint)

    ioHint = IOHint 0 0

haskellHint :: [ProfileHint](DNA.html#t:ProfileHint)

    haskellHint = HaskellHint 0

cudaHint :: [ProfileHint](DNA.html#t:ProfileHint)

    cudaHint = CUDAHint 0 0 0 0

Actors
======

<span class="keyword">data</span> Actor a b

This is the simplest kind of actor. It receives exactly one message of type `a` and produce a result of type `b`. It could only be constructed using `actor` function.

Instances

|                                                                                                                                                                              |     |
|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----|
| [Typeable](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Typeable-Internal.html#t:Typeable) (\* -&gt; \* -&gt; \*) [Actor](DNA.html#t:Actor) |     |

actor

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: (Serializable a, Serializable b)</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; (a -&gt; <a href="DNA.html#t:DNA">DNA</a> b)</td>
<td align="left"><p>data flow definition</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:Actor">Actor</a> a b</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

Smart constructor for `Actor`s. As the type signature shows, an `Actor` is constructed from a function that takes a parameter `a` and returns a result `b`. The `DNA` monad allows the actor to take further actions, such as spawning other actors or starting data transfers.

For example following actor adds one to its parameter

    succActor :: Actor Int Int
    succActor = actor $ \i -> return (i+1)

<span class="keyword">data</span> CollectActor a b

In contrast to a simple `Actor`, actors of this type can receive a group of messages. However, it will still produce just a singular message. In functional programming terms, this actor corresponds to a `fold`, which reduces an unordered set of messages into an aggregate output value. It could only be constructed using `collectActor` function.

Instances

|                                                                                                                                                                                            |     |
|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----|
| [Typeable](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Typeable-Internal.html#t:Typeable) (\* -&gt; \* -&gt; \*) [CollectActor](DNA.html#t:CollectActor) |     |

collectActor

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: (Serializable a, Serializable b, Serializable s)</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; (s -&gt; a -&gt; <a href="DNA.html#t:Kern">Kern</a> s)</td>
<td align="left"><p>stepper function</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:Kern">Kern</a> s</td>
<td align="left"><p>start value</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; (s -&gt; <a href="DNA.html#t:Kern">Kern</a> b)</td>
<td align="left"><p>termination function</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:CollectActor">CollectActor</a> a b</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

Just like a `fold`, a `CollectorActor` is defined in terms of an internal state which gets updated for every message received. To be precise, the state first gets initialised using a start value, then gets updated successively using the stepper function. Once all results have been received, the termination function generates the overall result value of the actor.

In this example actor sums its parameters. It's very simple actor. In this case type of accumulator (`s` above) is same as type of resulting value (`Double`) but this isn't necessary. It also doesn't do any IO.

    sumActor :: CollectorActor Double Double
    sumActor = collectActor
        (\sum a -> return (sum + a))
        (return 0)
        (\sum -> return sum)

Spawning
========

Actors could be spawned using start\* functions. They spawn new actors which are executed asynchronously and usually on remote nodes. Nodes for newly spawned actor(s) are taken from pool of free nodes. If there's not enough nodes it's runtime error. eval\* functions allows to execute actor synchronously.

Eval
----

eval

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: (Serializable a, Serializable b)</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; <a href="DNA.html#t:Actor">Actor</a> a b</td>
<td align="left"><p>Actor to execute</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; a</td>
<td align="left"><p>Value which is passed to an actor as parameter</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> b</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

The simplest form of actor execution: The actor is executed in the same Cloud Haskell process, with no new processes spawned.

evalClosure

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: (<a href="file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Typeable-Internal.html#t:Typeable">Typeable</a> a, <a href="file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Typeable-Internal.html#t:Typeable">Typeable</a> b)</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; Closure (<a href="DNA.html#t:Actor">Actor</a> a b)</td>
<td align="left"><p>Actor to execute</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; a</td>
<td align="left"><p>Value which is passed to an actor as parameter</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> b</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

Like `eval`, but uses a `Closure` of the actor code.

Spawn parameters
----------------

<span class="keyword">data</span> Spawn a

Monad for accumulating optional parameters for spawning processes. It exists only to (ab)use do-notation and meant to be used as follows:

    do useLocal
       return $(mkStaticClosure 'actorName)

Instances

|                                                                                                                                                          |     |
|----------------------------------------------------------------------------------------------------------------------------------------------------------|-----|
| [Monad](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Control-Monad.html#t:Monad) [Spawn](DNA.html#t:Spawn)                   |     |
| [Functor](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Control-Monad.html#t:Functor) [Spawn](DNA.html#t:Spawn)               |     |
| [Applicative](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Control-Applicative.html#t:Applicative) [Spawn](DNA.html#t:Spawn) |     |

useLocal :: [Spawn](DNA.html#t:Spawn) ()

With this parameter new actor will be spawned on same node as parent actor. In case of group of actors one of newly spawned actors will run on local node. Otherwise it will be spawned on other node. See documentation for `Res` for description of interaction of this flag with resource allocation.

failout :: [Spawn](DNA.html#t:Spawn) ()

Spawn the process using the "failout" fault-tolerance model. Only valid for group of processes (it's ignored for spawning single process actors). If some actor in group fails group will still continue.

respawnOnFail :: [Spawn](DNA.html#t:Spawn) ()

Try to respawn actor in case of crash.

debugFlags :: \[[DebugFlag](DNA.html#t:DebugFlag)\] -&gt; [Spawn](DNA.html#t:Spawn) ()

Set debugging flags. They are mostly useful for debugging DNA itself.

<span class="keyword">data</span> DebugFlag

Flags which could be passed to actors for debugging purposes

Constructors

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">CrashProbably <a href="file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Prelude.html#t:Double">Double</a></td>
<td align="left"><p>Crash during startup with given probability. Not all actors will honor that request</p></td>
</tr>
<tr class="even">
<td align="left">EnableDebugPrint <a href="file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Bool.html#t:Bool">Bool</a></td>
<td align="left"><p>Enable debug printing. If parameter is true child actors will have debug printing enabled too.</p></td>
</tr>
</tbody>
</table>

Instances

|                                                                                                                                                                             |     |
|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----|
| [Eq](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Eq.html#t:Eq) [DebugFlag](DNA.html#t:DebugFlag)                                          |     |
| [Show](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Text-Show.html#t:Show) [DebugFlag](DNA.html#t:DebugFlag)                                    |     |
| [Generic](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/GHC-Generics.html#t:Generic) [DebugFlag](DNA.html#t:DebugFlag)                           |     |
| [Binary](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/binary-0.7.1.0/Data-Binary.html#t:Binary) [DebugFlag](DNA.html#t:DebugFlag)                            |     |
| [Typeable](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Typeable-Internal.html#t:Typeable) \* [DebugFlag](DNA.html#t:DebugFlag)            |     |
| <span class="keyword">type</span> [Rep](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/GHC-Generics.html#t:Rep) [DebugFlag](DNA.html#t:DebugFlag) |     |

Resources
---------

These data types are used for describing how much resources should be allocated to nodes and are passed as parameters to start\* functions.

<span class="keyword">data</span> Res

This describes how many nodes we want to allocate either to a single actor process or to the group of processes as whole. We can either request exactly *n* nodes or a fraction of the total pool of free nodes. If there isn't enough nodes in the pool to satisfy request it will cause runtime error.

Local node (which could be added using `useLocal`) is added in addition to this. If in the end 0 nodes will be allocated it will cause runtime error too.

Constructors

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">N <a href="file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int">Int</a></td>
<td align="left"><p>Fixed number of nodes</p></td>
</tr>
<tr class="even">
<td align="left">Frac <a href="file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Prelude.html#t:Double">Double</a></td>
<td align="left"><p>Fraction of nodes. Should lie in <em>(0,1]</em> range.</p></td>
</tr>
</tbody>
</table>

Instances

|                                                                                                                                                                 |     |
|-----------------------------------------------------------------------------------------------------------------------------------------------------------------|-----|
| [Show](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Text-Show.html#t:Show) [Res](DNA.html#t:Res)                                    |     |
| [Generic](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/GHC-Generics.html#t:Generic) [Res](DNA.html#t:Res)                           |     |
| [Binary](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/binary-0.7.1.0/Data-Binary.html#t:Binary) [Res](DNA.html#t:Res)                            |     |
| [Typeable](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Typeable-Internal.html#t:Typeable) \* [Res](DNA.html#t:Res)            |     |
| <span class="keyword">type</span> [Rep](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/GHC-Generics.html#t:Rep) [Res](DNA.html#t:Res) |     |

<span class="keyword">data</span> ResGroup

Describes how to divide allocated nodes between worker processes.

Constructors

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">NWorkers <a href="file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int">Int</a></td>
<td align="left"><p>divide nodes evenly between <em>n</em> actors.</p></td>
</tr>
<tr class="even">
<td align="left">NNodes <a href="file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int">Int</a></td>
<td align="left"><p>Allocate no less that <em>n</em> nodes for each actors. DSL will try to create as many actor as possible under given constraint</p></td>
</tr>
</tbody>
</table>

Instances

|                                                                                                                                                                           |     |
|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----|
| [Show](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Text-Show.html#t:Show) [ResGroup](DNA.html#t:ResGroup)                                    |     |
| [Generic](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/GHC-Generics.html#t:Generic) [ResGroup](DNA.html#t:ResGroup)                           |     |
| [Binary](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/binary-0.7.1.0/Data-Binary.html#t:Binary) [ResGroup](DNA.html#t:ResGroup)                            |     |
| [Typeable](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Typeable-Internal.html#t:Typeable) \* [ResGroup](DNA.html#t:ResGroup)            |     |
| <span class="keyword">type</span> [Rep](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/GHC-Generics.html#t:Rep) [ResGroup](DNA.html#t:ResGroup) |     |

<span class="keyword">data</span> Location

Describes where actor should be spawned.

Constructors

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">Remote</td>
<td align="left"><p>Will be spawned on some other node</p></td>
</tr>
<tr class="even">
<td align="left">Local</td>
<td align="left"><p>Will be spawned on the same node</p></td>
</tr>
</tbody>
</table>

Instances

|                                                                                                                                                                           |     |
|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----|
| [Eq](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Eq.html#t:Eq) [Location](DNA.html#t:Location)                                          |     |
| [Ord](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Ord.html#t:Ord) [Location](DNA.html#t:Location)                                       |     |
| [Show](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Text-Show.html#t:Show) [Location](DNA.html#t:Location)                                    |     |
| [Generic](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/GHC-Generics.html#t:Generic) [Location](DNA.html#t:Location)                           |     |
| [Binary](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/binary-0.7.1.0/Data-Binary.html#t:Binary) [Location](DNA.html#t:Location)                            |     |
| [Typeable](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Typeable-Internal.html#t:Typeable) \* [Location](DNA.html#t:Location)            |     |
| <span class="keyword">type</span> [Rep](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/GHC-Generics.html#t:Rep) [Location](DNA.html#t:Location) |     |

availableNodes :: [DNA](DNA.html#t:DNA) [Int](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int)

Returns the number of nodes that are available at the moment for spawning of remote processes.

waitForResources :: [Shell](DNA.html#t:Shell) a b -&gt; [DNA](DNA.html#t:DNA) ()

Barrier that ensures that all resources associated with the given actor have been returned to pool and can be re-allocated. It will block until resources are returned.

N.B. It only ensures that actor released resources. They could be taken by another start\* function.

Function to spawn new actors
----------------------------

All functions for starting new actors following same pattern. They take parameter which describe how many nodes should be allocated to actor(s) and `Closure` to actor to be spawned. They all return handle to running actor (see documentation of `Shell` for details).

Here is example of spawning single actor on remote node. To be able to create `Closure` to execute actor on remote node we need to make it "remotable". For details of `remotable` semantics refer to distributed-process documentation,. (This could change in future version of `distributed-process` when it start use StaticPointers language extension)

    someActor :: Actor Int Int
    someActor = actor $ \i -> ...

    remotable [ 'someActor ]

Finally we start actor and allocate 3 nodes to it:

    do a <- startActor (N 3) (return $(mkStaticClosure 'someActor))
       ...

startActor

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: (Serializable a, Serializable b)</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; <a href="DNA.html#t:Res">Res</a></td>
<td align="left"><p>How many nodes do we want to allocate for actor</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:Spawn">Spawn</a> (Closure (<a href="DNA.html#t:Actor">Actor</a> a b))</td>
<td align="left"><p>Actor to spawn</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> (<a href="DNA.html#t:Shell">Shell</a> (<a href="DNA.html#t:Val">Val</a> a) (<a href="DNA.html#t:Val">Val</a> b))</td>
<td align="left"><p>Handle to spawned actor</p></td>
</tr>
</tbody>
</table>

Starts a single actor as a new process, and returns the handle to the running actor.

startGroup

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: (Serializable a, Serializable b)</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; <a href="DNA.html#t:Res">Res</a></td>
<td align="left"><p>How many nodes do we want to allocate for actor</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:ResGroup">ResGroup</a></td>
<td align="left"><p>How to divide nodes between actors in group</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; <a href="DNA.html#t:Spawn">Spawn</a> (Closure (<a href="DNA.html#t:Actor">Actor</a> a b))</td>
<td align="left"><p>Actor to spawn</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> (<a href="DNA.html#t:Shell">Shell</a> (<a href="DNA.html#t:Scatter">Scatter</a> a) (<a href="DNA.html#t:Grp">Grp</a> b))</td>
<td align="left"><p>Handle to spawned actor</p></td>
</tr>
</tbody>
</table>

Start a group of actor processes

startCollector

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: (Serializable a, Serializable b)</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; <a href="DNA.html#t:Res">Res</a></td>
<td align="left"><p>How many nodes do we want to allocate for actor</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:Spawn">Spawn</a> (Closure (<a href="DNA.html#t:CollectActor">CollectActor</a> a b))</td>
<td align="left"><p>Actor to spawn</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> (<a href="DNA.html#t:Shell">Shell</a> (<a href="DNA.html#t:Grp">Grp</a> a) (<a href="DNA.html#t:Val">Val</a> b))</td>
<td align="left"><p>Handle to spawned actor</p></td>
</tr>
</tbody>
</table>

As `startActor`, but starts a single collector actor.

startCollectorTree

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: Serializable a</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; <a href="DNA.html#t:Spawn">Spawn</a> (Closure (<a href="DNA.html#t:CollectActor">CollectActor</a> a a))</td>
<td align="left"><p>Actor to spawn</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> (<a href="DNA.html#t:Shell">Shell</a> (<a href="DNA.html#t:Grp">Grp</a> a) (<a href="DNA.html#t:Val">Val</a> a))</td>
<td align="left"><p>Handle to spawned actor</p></td>
</tr>
</tbody>
</table>

Start a group of collector actor processes. It always require one node.

startCollectorTreeGroup

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: Serializable a</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; <a href="DNA.html#t:Res">Res</a></td>
<td align="left"><p>How many nodes do we want to allocate for group of actors</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:Spawn">Spawn</a> (Closure (<a href="DNA.html#t:CollectActor">CollectActor</a> a a))</td>
<td align="left"><p>Actor to spawn</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> (<a href="DNA.html#t:Shell">Shell</a> (<a href="DNA.html#t:Grp">Grp</a> a) (<a href="DNA.html#t:Grp">Grp</a> a))</td>
<td align="left"><p>Handle to spawned actor</p></td>
</tr>
</tbody>
</table>

Start a group of collector actor processes. It always require one node per collector.

Shell
-----

<span class="keyword">data</span> Shell a b

Handle of a running actor or group. Note that we treat actors and groups of actors uniformly here. Shell data type has two type parameters which describe what kind of data actor receives or produces. For example:

    Shell (InputTag a) (OutputTag b)

Also both input and output types have tags which describe how many messages data type produces and how this actor could be connected with others. It means that shell receives message(s) of type a and produce message(s) of type b. We support tags `Val`, `Grp` and `Scatter`.

Instances

|                                                                                                                                                                              |     |
|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----|
| [Generic](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/GHC-Generics.html#t:Generic) ([Shell](DNA.html#t:Shell) a b)                              |     |
| [Binary](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/binary-0.7.1.0/Data-Binary.html#t:Binary) ([Shell](DNA.html#t:Shell) a b)                               |     |
| [Typeable](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Typeable-Internal.html#t:Typeable) (\* -&gt; \* -&gt; \*) [Shell](DNA.html#t:Shell) |     |
| <span class="keyword">type</span> [Rep](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/GHC-Generics.html#t:Rep) ([Shell](DNA.html#t:Shell) a b)    |     |

<span class="keyword">data</span> Val a

The actor receives/produces a single value, respectively.

Instances

|                                                                                                                                                                 |     |
|-----------------------------------------------------------------------------------------------------------------------------------------------------------------|-----|
| [Typeable](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Typeable-Internal.html#t:Typeable) (\* -&gt; \*) [Val](DNA.html#t:Val) |     |

<span class="keyword">data</span> Grp a

The actor receives/produces an unordered group of values.

Instances

|                                                                                                                                                                 |     |
|-----------------------------------------------------------------------------------------------------------------------------------------------------------------|-----|
| [Typeable](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Typeable-Internal.html#t:Typeable) (\* -&gt; \*) [Grp](DNA.html#t:Grp) |     |

<span class="keyword">data</span> Scatter a

Only appears as an input tag. It means that we may want to scatter values to a set of running actors.

Instances

|                                                                                                                                                                         |     |
|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----|
| [Typeable](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Typeable-Internal.html#t:Typeable) (\* -&gt; \*) [Scatter](DNA.html#t:Scatter) |     |

Connecting actors
=================

Each actor must be connected to exactly one destination and consequently could only receive input from a single source. Trying to connect an actor twice will result in a runtime error.

sendParam

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: Serializable a</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; a</td>
<td align="left"><p>Parameter to send</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:Shell">Shell</a> (<a href="DNA.html#t:Val">Val</a> a) b</td>
<td align="left"><p>Actor to send parameter to</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> ()</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

Send a value to an actor.

broadcast

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: Serializable a</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; a</td>
<td align="left"><p>Parameter to send</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:Shell">Shell</a> (<a href="DNA.html#t:Scatter">Scatter</a> a) b</td>
<td align="left"><p>Group of actors to send parameter to</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> ()</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

Send same value to all actors in group.

distributeWork

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: Serializable b</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; a</td>
<td align="left"><p>Parameter we want to send</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; (<a href="file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Int.html#t:Int">Int</a> -&gt; a -&gt; [b])</td>
<td align="left"><p>Function which distribute work between actors. First parameter is length of list to produce. It must generate list of required length.</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; <a href="DNA.html#t:Shell">Shell</a> (<a href="DNA.html#t:Scatter">Scatter</a> b) c</td>
<td align="left"><p>Group of actors to send parameter to</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> ()</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

Distribute work between group of actors. `distributeWork a f` will send values produced by function `f` to each actor in group. Computation is performed locally.

connect

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: (Serializable b, <a href="file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Typeable-Internal.html#t:Typeable">Typeable</a> tag)</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; <a href="DNA.html#t:Shell">Shell</a> a (tag b)</td>
<td align="left"><p>Actor which produce message(s)</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:Shell">Shell</a> (tag b) c</td>
<td align="left"><p>Actor which receives message(s)</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> ()</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

Connect output of one actor to input of another actor.

<span class="keyword">data</span> FileChan a

Instances

|                                                                                                                                                                               |     |
|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----|
| [Show](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Text-Show.html#t:Show) ([FileChan](DNA.html#t:FileChan) a)                                    |     |
| [Generic](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/GHC-Generics.html#t:Generic) ([FileChan](DNA.html#t:FileChan) a)                           |     |
| [Binary](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/binary-0.7.1.0/Data-Binary.html#t:Binary) ([FileChan](DNA.html#t:FileChan) a)                            |     |
| [Typeable](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Typeable-Internal.html#t:Typeable) (\* -&gt; \*) [FileChan](DNA.html#t:FileChan)     |     |
| <span class="keyword">type</span> [Rep](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/GHC-Generics.html#t:Rep) ([FileChan](DNA.html#t:FileChan) a) |     |

createFileChan :: [Location](DNA.html#t:Location) -&gt; [String](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-String.html#t:String) -&gt; [DNA](DNA.html#t:DNA) ([FileChan](DNA.html#t:FileChan) a)

Allocates a new file channel for sharing data between actors.

Promises
========

<span class="keyword">data</span> Promise a

Result of an actor's computation. It could be generated by `delay` and actual value extracted by `await`

    do ...
       p <- delay someActor
       ...
       a <- await p

delay

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: Serializable b</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; <a href="DNA.html#t:Location">Location</a></td>
<td align="left"> </td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:Shell">Shell</a> a (<a href="DNA.html#t:Val">Val</a> b)</td>
<td align="left"><p>Actor to obtain promise from.</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> (<a href="DNA.html#t:Promise">Promise</a> b)</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

Obtains a promise from a shell. This amounts to connecting the actor.

await

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: Serializable a</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; <a href="DNA.html#t:Promise">Promise</a> a</td>
<td align="left"><p>Promise to extract value from</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> a</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

Extract value from `Promise`, will block until value arrives

<span class="keyword">data</span> Group a

Like `Promise`, but stands for the a group of results, as generated by an actor group. It could be used in likewise manner. In example below values produced by group of actors `grp` are summed in call to `gather`.

    do ...
       p <- delayGroup grp
       ...
       a <- gather p (+) 0

delayGroup

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: Serializable b</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; <a href="DNA.html#t:Shell">Shell</a> a (<a href="DNA.html#t:Grp">Grp</a> b)</td>
<td align="left"><p>Actor to obtain promise from</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> (<a href="DNA.html#t:Group">Group</a> b)</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

Like `delay`, but for a `Grp` of actors. Consequently, we produce a promise `Group`.

gather

Arguments

<table>
<colgroup>
<col width="50%" />
<col width="50%" />
</colgroup>
<tbody>
<tr class="odd">
<td align="left">:: Serializable a</td>
<td align="left"> </td>
</tr>
<tr class="even">
<td align="left">=&gt; <a href="DNA.html#t:Group">Group</a> a</td>
<td align="left"><p>Promise to use.</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; (b -&gt; a -&gt; b)</td>
<td align="left"><p>Stepper function (called for each message)</p></td>
</tr>
<tr class="even">
<td align="left">-&gt; b</td>
<td align="left"><p>Initial value</p></td>
</tr>
<tr class="odd">
<td align="left">-&gt; <a href="DNA.html#t:DNA">DNA</a> b</td>
<td align="left"> </td>
</tr>
</tbody>
</table>

Obtains results from a group of actors by folding over the results. It behaves like `CollectActor` but all functions are evaluated locally. It will block until all messages are collected.

Reexports
=========

<span class="keyword">class</span> [Monad](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Control-Monad.html#t:Monad) m =&gt; MonadIO m <span class="keyword">where</span>

Methods

liftIO :: [IO](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/System-IO.html#t:IO) a -&gt; m a

Instances

|                                                                                                                                                                                                      |     |
|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----|
| [MonadIO](DNA.html#t:MonadIO) [IO](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/System-IO.html#t:IO)                                                                     |     |
| [MonadIO](DNA.html#t:MonadIO) Process                                                                                                                                                                |     |
| [MonadIO](DNA.html#t:MonadIO) NC                                                                                                                                                                     |     |
| [MonadIO](DNA.html#t:MonadIO) [Kern](DNA.html#t:Kern)                                                                                                                                                |     |
| [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (MaybeT m)                                                                                                                       |     |
| [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (ListT m)                                                                                                                        |     |
| [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (IdentityT m)                                                                                                                    |     |
| [MonadIO](DNA.html#t:MonadIO) (MxAgent s)                                                                                                                                                            |     |
| [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (StateT s m)                                                                                                                     |     |
| (Error e, [MonadIO](DNA.html#t:MonadIO) m) =&gt; [MonadIO](DNA.html#t:MonadIO) (ErrorT e m)                                                                                                          |     |
| ([Monoid](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Monoid.html#t:Monoid) w, [MonadIO](DNA.html#t:MonadIO) m) =&gt; [MonadIO](DNA.html#t:MonadIO) (WriterT w m)  |     |
| ([Monoid](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Monoid.html#t:Monoid) w, [MonadIO](DNA.html#t:MonadIO) m) =&gt; [MonadIO](DNA.html#t:MonadIO) (WriterT w m)  |     |
| [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (StateT s m)                                                                                                                     |     |
| [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (ReaderT r m)                                                                                                                    |     |
| [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (ExceptT e m)                                                                                                                    |     |
| [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (ContT r m)                                                                                                                      |     |
| [MonadIO](DNA.html#t:MonadIO) m =&gt; [MonadIO](DNA.html#t:MonadIO) (ProgramT instr m)                                                                                                               |     |
| ([Monoid](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Monoid.html#t:Monoid) w, [MonadIO](DNA.html#t:MonadIO) m) =&gt; [MonadIO](DNA.html#t:MonadIO) (RWST r w s m) |     |
| ([Monoid](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/base-4.7.0.2/Data-Monoid.html#t:Monoid) w, [MonadIO](DNA.html#t:MonadIO) m) =&gt; [MonadIO](DNA.html#t:MonadIO) (RWST r w s m) |     |

remotable :: \[[Name](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/template-haskell-2.9.0.0/Language-Haskell-TH-Syntax.html#t:Name)\] -&gt; [Q](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/template-haskell-2.9.0.0/Language-Haskell-TH-Syntax.html#t:Q) \[[Dec](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/template-haskell-2.9.0.0/Language-Haskell-TH-Syntax.html#t:Dec)\]

mkStaticClosure :: [Name](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/template-haskell-2.9.0.0/Language-Haskell-TH-Syntax.html#t:Name) -&gt; [Q](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/template-haskell-2.9.0.0/Language-Haskell-TH-Syntax.html#t:Q) [Exp](file:///apgpu03/data/pw410/ghc/share/doc/ghc/html/libraries/template-haskell-2.9.0.0/Language-Haskell-TH-Syntax.html#t:Exp)

Produced by [Haddock](http://www.haskell.org/haddock/) version 2.14.3


