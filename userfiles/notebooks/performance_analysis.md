
## Performance Analysis Markdown (CA1 Update2)
<b>ST1522 <span style="color: red;">||</span> DAAA/FT/2B/04 <span style="color: red;">||</span> P2518622</b>

<b>Chan Jun Kai Jayden</b>

This markdown document will go over the performance (in terms of time) of the m1 and m2 runs (all runs are WARM in the interest of time)

---

<i>Please do look into /evidence/ to see  screenshots and videos taken when running this analysis, as well as /notebooks/M1_validation, which hosts most of the code used in update2.</i>


Three warm runs were conducted for each MapReduce job using the same reducer configuration. M1 recorded a median total runtime of 609.9 seconds, with a range of 64.9 seconds (597.8–662.7 seconds). M2 was considerably faster, recording a median of 123.0 seconds and a range of just 1.6 seconds (122.2–123.8 seconds).

M1 processed approximately 663 MB of input (looking at space taken in windows filesystem GUI), launching 191 map tasks and generating 785.5 MB of shuffle data (M1_validation.ipynb). In comparison, M2 processed approximately 26 MB, launching 9 map tasks and generating 26.9 MB of shuffle data. Both jobs used two reducers. This consistent reducer configuration allows a fairer comparison of their execution behaviour.

Although M1 processed approximately 25 times more input data, its runtime was only around five times longer. Output materialisation took a median of 3.7 seconds for both jobs.

One limitation I might be able to point out is that all measurements were warm runs on a single-NodeManager with 3 datanodes, maybe a nodemanger for each datanode would better reflect a more commonplace implementation of apache hadoop in the real world? block size might also contribute, given that I didn't change it from the previous number of 4mb, meaning that the nodes had to deal with more blocks of 4mb each.