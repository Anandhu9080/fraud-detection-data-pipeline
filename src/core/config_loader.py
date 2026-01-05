

# Here we will load the yaml for the whole project

import os
import yaml

class Config:
    """
          cfg = Config().data
          bronze_path = cfg["paths"]["bronze"]

    """


    def __init__(self, path: str =  None):
        if path is None:

            # project_root/config/config.yaml

            current_file = os.path.abspath(__file__)
            project_root = os.path.dirname(os.path.dirname(os.path.dirname(current_file)))
            path = os.path.join(project_root, "config", "config.yaml")
        self.data=self._load_yaml(path)



    def _load_yaml(self,path:str):
        with open(path, "r") as f:
            return yaml.safe_load(f)




