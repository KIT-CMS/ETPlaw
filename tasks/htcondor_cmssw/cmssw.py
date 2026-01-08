import os
import subprocess

import law
import luigi
from law.util import interruptable_popen, quote_cmd, rel_path

from ..htcondor.bundle_files import BundleRepo
from ..htcondor.htcondor import ETP_HTCondorWorkflow
from .bundle_cmssw_in_sandbox import BundleCMSSWTask

law.contrib.load("tasks", "cms", "wlcg", "git")

logger = law.logger.get_logger(__name__)

class ETP_CMSSW_HTCondorWorkflow(ETP_HTCondorWorkflow):

    # we need to set the checksum manually as the CMSSW repo is not there yet when the checksum is calculated.
    # Disableing the checksumming leads to other problems, as the checksum is used to create the bundle file name.
    git_cmssw_hash = luigi.Parameter(
        default="",
        description="git hash of the cmssw repository. This is only used to set a unique name for the bundle file.",
    )
    cmssw_version = luigi.Parameter(
        description="CMSSW version to bundle.",
    )

    cmssw_branch = luigi.Parameter(
        description="The CMSSW git branch to use with the chosen cmssw version",
    )

    cmssw_scram_arch = luigi.Parameter(
        description="CMSSW scram architecture.",
    )
    tolerance = luigi.FloatParameter(
        default=0.5,
        description="number of failed tasks to still consider the task successful; relative "
        "fraction (<= 1) or absolute value (> 1); default: 0.0",
    )

    # These parameters are not overwritten by the reqs() method.
    exclude_params_req = set(
        [
            "emb_files_per_job",
            "retries",
            "htcondor_walltime",
            "htcondor_request_cpus",
            "htcondor_request_memory",
            "htcondor_request_disk",
        ]
    )
    
    def htcondor_bootstrap_file(self):
        """Path to the bootstrap file thats used to setup the environment in the docker containers."""
        bootstrap_file = law.util.rel_path(__file__, "bootstrap_cmssw_job.sh")
        return law.JobInputFile(bootstrap_file, share=True, render_job=True)
    
    def htcondor_workflow_requires(self):
        """Adds the repo and software bundling as requirements"""
        reqs = super().htcondor_workflow_requires()

        custom_tag = self.cmssw_branch
        if self.git_cmssw_hash:
            custom_tag += f".{self.git_cmssw_hash}"

        # add repo and software bundling as requirements when getenv is not requested
        reqs["cmssw"] = BundleCMSSWTask.req(
            self,
            custom_checksum=custom_tag,
            sandbox=f"singularity::{self.htcondor_container_image}",
            n_compile_cores=self.htcondor_request_cpus,
        )
        return reqs

    def htcondor_job_config(self, plain_config, job_num, branches):
        """
        Add cmssw related variables like the version and the path to the htcondor job config
        which should be rendered in the bootrap script
        """
        config = super().htcondor_job_config(plain_config, job_num, branches)

        reqs = self.htcondor_workflow_requires()

        # add cmssw bundle variables:
        # the path to the bundled CMSSW directory archives e.g.: 'root://cmsdcache-kit-disk.gridka.de:1094//store/user/<user>/run3_embedding/bundles'
        config.render_variables["cmssw_uris"] = ",".join(
            reqs["cmssw"].single_output().parent.uri(return_all=True)
        )
        # the pattern for the filenames with a star as placeholder e.g.: CMSSW_14_2_0_pre3.7e6ac64.*.tgz
        config.render_variables["cmssw_pattern"] = os.path.basename(
            reqs["cmssw"].get_file_pattern()
        )
        config.render_variables["cmssw_version"] = self.cmssw_version
        config.render_variables["cmssw_scram_arch"] = self.cmssw_scram_arch

        return config

    def run_cmssw_shell(self, cmd):
        """Run a shell command in the CMSSW environment."""
        # load and parse env file created in bootstrap_cmssw_job script
        env_file = os.path.join(os.environ["BASE_DIR"], "cmssw.env")
        env = {}
        with open(env_file, "r") as f:
            previous_line_key = ""
            for line in f:
                # some env variables (like BASH_FUNC_cmsrel and BASH_FUNC_cmsenv) span multiple lines
                # and therefore cause problems when parsing the env file line by line.
                if line.startswith("}"):
                    # add a ";" to end the bash command in the brevious line
                    env[previous_line_key] = env[previous_line_key] + "; " + line
                    continue
                key, value = line.strip().split("=", 1)
                env[key] = value
                previous_line_key = key

        if type(cmd) == str:
            cmd = [cmd]
        # run the command in the CMSSW environment
        code, out, err = interruptable_popen(
            cmd, shell=True, executable="/bin/bash", stdout=subprocess.PIPE, env=env
        )

        if code != 0:
            logger.error(f"output: {out}\ncode: {code}\nerror: {err}")
            raise Exception(f"executing the cmsdriver command failed: {cmd}")
        return code, out, err

    def run_cms_driver(self, process_name="", **kwargs):
        """Run a cmsDriver.py command in the CMSSW environment and copy the output file to the remote location specified in output().

        :param process_name: Name of the python configuration fragment file to use for the GEN step (default: "").
        :type process_name: str
        :param kwargs: Arguments to pass to the cmsDriver.py command. Either the data or mc argument must be set to True.
            - If the data argument is set to True, the allowed arguments are:
                - step
                - data
                - scenario
                - conditions
                - era
                - eventcontent
                - datatier
                - customise
                - filein
                - fileout
                - number.
            - If the mc argument is set to True, the allowed arguments are:
                - step
                - mc
                - beamspot
                - geometry
                - era
                - conditions
                - eventcontent
                - datatier
                - customise
                - customise_commands
                - filein
                - fileout
                - number.

            The fileout argument is ignored and the path specified in the output() method is used.
        """
        # define allowed arguments for the data and mc cmsDriver.py commands
        allowed_data_args = [
            "step",
            "processName",
            "data",
            "scenario",
            "conditions",
            "era",
            "eventcontent",
            "datatier",
            "customise",
            "customise_commands",
            "inputCommands",
            "procModifiers",
            "filein",
            "fileout",
            "number",
        ]
        allowed_mc_args = [
            "step",
            "processName",
            "mc",
            "beamspot",
            "geometry",
            "era",
            "conditions",
            "eventcontent",
            "datatier",
            "customise",
            "customise_commands",
            "inputCommands",
            "procModifiers",
            "filein",
            "fileout",
            "number",
        ]
        # some checks that mc and data are not set at the same time
        if kwargs.get("data") == None and kwargs.get("mc") == None:
            raise ValueError("Either the data or mc argument must be set to True.")

        if kwargs.get("data") == True and kwargs.get("mc") == True:
            raise ValueError("Only one of the data or mc argument can be set to True.")

        if kwargs.get("fileout") != None:
            logger.warning(
                "The fileout argument is ignored and the path specified in the output() method is used."
            )
            del kwargs["fileout"]

        # build the cmsDriver.py command and check depending of the data or mc argument if the arguments are allowed
        cmd = f"cmsDriver.py {process_name}"
        if kwargs.get("data") == True:
            allowed_args = allowed_data_args
            cmd += " --data"
            kwargs.pop("data")
        elif kwargs.get("mc") == True:
            allowed_args = allowed_mc_args
            cmd += " --mc"
            kwargs.pop("mc")

        for key, value in kwargs.items():
            if key in allowed_args:
                cmd += f" --{key} {value}"
            else:
                raise ValueError(
                    f"Argument {key} is not allowed or implemented in the cmsdriver command."
                )
        # define a temporary local output file
        local_output = os.path.join(os.environ["BASE_DIR"], "cmsdriver_output.root")
        cmd += f" --fileout file:{local_output}"

        # Specify the output python configuration file. This is then called by cmsRun.
        # This is needed, because we want to run multithreaded and the --nThreads argument in cmsDriver.py is not working.
        cmd += f" --python_filename cmsdriver_config.py --no_exec"

        logger.info(f"Running cmsDriver.py command: {cmd}")
        code, out, err = self.run_cmssw_shell(cmd)
        logger.info(f"cmsDriver.py output:\n{out}")

        # run the cmsRun command with the output python configuration file
        logger.info(f"Running cmsRun with {self.htcondor_request_cpus} cores")
        code, out, err = self.run_cmssw_shell(
            f"cmsRun -n {self.htcondor_request_cpus} cmsdriver_config.py"
        )
        logger.info(f"cmsRun output:\n{out}")

        logger.info("Copying output file to the remote location specified in output()")
        # try to copy to the remote location and retry 10 times while waiting 5min between.
        # see https://github.com/riga/law/blob/0f619e5b556e04119e843a5c149afbd74d5d9d54/law/contrib/gfal/target.py#L332
        # and https://github.com/riga/law/blob/0f619e5b556e04119e843a5c149afbd74d5d9d54/law/target/remote/interface.py#L84
        self.output().copy_from_local(local_output, retries=10, retry_delay=5 * 60)
        logger.info(f"Output file copied")
