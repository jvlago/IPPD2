package ippd;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Q1: Quantidade total de acessos (ignorando o cabeçalho do CSV).
 */
public class Q1TotalAcessos extends Configured implements Tool {

    public static class CountMapper extends Mapper<LongWritable, Text, NullWritable, LongWritable> {
        private static final LongWritable ONE = new LongWritable(1L);

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            if (LogParser.parseLine(value.toString()) != null) {
                context.write(NullWritable.get(), ONE);
            }
        }
    }

    public static class TotalReducer extends Reducer<NullWritable, LongWritable, NullWritable, LongWritable> {
        private final LongWritable result = new LongWritable();

        @Override
        protected void reduce(NullWritable key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {
            long sum = 0L;
            for (LongWritable val : values) {
                sum += val.get();
            }
            result.set(sum);
            context.write(NullWritable.get(), result);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Uso: Q1TotalAcessos <entrada_hdfs> <saida_hdfs>");
            return 1;
        }

        Configuration conf = getConf();
        Job job = Job.getInstance(conf, "Q1 - Total de Acessos");
        job.setJarByClass(Q1TotalAcessos.class);

        job.setMapperClass(CountMapper.class);
        job.setCombinerClass(TotalReducer.class);
        job.setReducerClass(TotalReducer.class);
        job.setNumReduceTasks(1);

        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(LongWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Configuration(), new Q1TotalAcessos(), args);
        System.exit(exitCode);
    }
}
